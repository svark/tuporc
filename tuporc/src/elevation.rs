use std::env;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::mem::size_of;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::ptr::{null, null_mut};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam::channel::{bounded, unbounded, Sender};
use eyre::{bail, eyre, Context, Report, Result};
use tupetw::{DynDepTracker, EventHeader, EventType};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, ERROR_PIPE_CONNECTED, ERROR_PIPE_LISTENING,
    INVALID_HANDLE_VALUE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, TokenElevation, TOKEN_ELEVATION, TOKEN_QUERY,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX, PIPE_ACCESS_OUTBOUND,
    SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, GetNamedPipeClientProcessId, GetNamedPipeServerProcessId,
    SetNamedPipeHandleState, PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS, PIPE_WAIT,
};
use windows_sys::Win32::System::SystemInformation::GetSystemDirectoryW;
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetExitCodeProcess, GetProcessId, OpenProcess, OpenProcessToken,
    WaitForSingleObject, CREATE_NO_WINDOW, INFINITE, PROCESS_SYNCHRONIZE,
};
use windows_sys::Win32::UI::Shell::{
    ShellExecuteExW, SEE_MASK_NOASYNC, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW,
};
use windows_sys::Win32::UI::WindowsAndMessaging::SW_HIDE;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const START_TRACE: u8 = 1;
const STOP_TRACE: u8 = 2;
const TUPORC_TRACE_PREFIX: &str = "n4r1b-tuporc-";
const PLA_E_DCS_NOT_FOUND: i32 = -2144337918;

// Use separate pipes so a blocking Windows read cannot stall a write.
pub(crate) struct TraceSession {
    control: Option<File>,
    reader: Option<JoinHandle<Result<()>>>,
}

impl TraceSession {
    pub(crate) fn start(sender: Sender<EventHeader>) -> Result<Self> {
        let pid = std::process::id();
        let events = create_pipe(pid, "events", PIPE_ACCESS_DUPLEX)?;
        let control = create_pipe(pid, "control", PIPE_ACCESS_OUTBOUND)?;
        let helper = launch_elevated(&format!("--trace-helper {pid}"))
            .wrap_err("Could not start the elevated ETW helper")?;
        Self::connect(sender, events, control, &helper)
    }

    fn connect(
        sender: Sender<EventHeader>,
        events: File,
        mut control: File,
        helper: &OwnedHandle,
    ) -> Result<Self> {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        connect_pipe(&events, helper, deadline)?;
        connect_pipe(&control, helper, deadline)?;

        let (ready_tx, ready_rx) = bounded(1);
        let reader = thread::spawn(move || {
            let mut events = BufReader::new(events);
            let ready = match read_message(&mut events) {
                Ok(None) => Ok(()),
                Ok(Some(_)) => Err(eyre!("ETW helper sent an event before startup")),
                Err(error) => Err(error),
            };
            let started = ready.is_ok();
            if ready_tx.send(ready).is_err() || !started {
                return Ok(());
            }
            while let Some(event) = read_message(&mut events)? {
                sender.send(event).wrap_err("ETW event receiver closed")?;
            }
            Ok(())
        });
        control.write_all(&[START_TRACE])?;
        ready_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .wrap_err("Waiting for the ETW helper to start")??;
        Ok(Self {
            control: Some(control),
            reader: Some(reader),
        })
    }

    pub(crate) fn try_stop(&mut self) -> Result<()> {
        if let Some(mut control) = self.control.take() {
            let stop = control.write_all(&[STOP_TRACE]);
            drop(control);
            let read = self
                .reader
                .take()
                .unwrap()
                .join()
                .map_err(|_| eyre!("ETW pipe reader panicked"))?;
            read?;
            stop.wrap_err("Could not stop the ETW helper")?;
        }
        Ok(())
    }
}

pub(crate) fn trace_helper(pid: u32) -> Result<()> {
    let events = open_pipe(pid, "events", true)?;
    let mut control = open_pipe(pid, "control", false)?;
    let mut command = [0];
    control.read_exact(&mut command)?;
    if command[0] != START_TRACE {
        bail!("Invalid ETW start request");
    }

    let mut events = BufWriter::new(events);
    let (tx, rx) = unbounded();
    let mut tracker = DynDepTracker::build(pid, tx);
    if let Err(error) = tracker.start_and_process_named(trace_name(pid)) {
        write_message(&mut events, Err(error.to_string()))?;
        return events.flush().map_err(Into::into);
    }
    write_message(&mut events, Ok(None))?;
    events.flush()?;
    let writer = thread::spawn(move || -> Result<_> {
        for event in rx {
            write_message(&mut events, Ok(Some(event_fields(&event))))?;
        }
        Ok(events)
    });

    // EOF also stops the trace if the original process exits unexpectedly.
    let stop_request = control.read_exact(&mut command);
    let stopped = tracker.try_stop();
    drop(tracker);
    let mut events = writer
        .join()
        .map_err(|_| eyre!("ETW pipe writer panicked"))??;
    stop_request?;
    if command[0] != STOP_TRACE {
        bail!("Invalid ETW stop request");
    }
    write_message(
        &mut events,
        stopped.map(|_| None).map_err(|error| error.to_string()),
    )?;
    events.flush()?;
    Ok(())
}

fn pipe_name(pid: u32, purpose: &str) -> String {
    format!(r"\\.\pipe\tuporc-etw-{pid}-{purpose}")
}

fn create_pipe(pid: u32, purpose: &str, direction: u32) -> io::Result<File> {
    let name: Vec<_> = pipe_name(pid, purpose).encode_utf16().chain([0]).collect();
    // The default pipe DACL allows the creator and elevated administrators to connect.
    let handle = unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            direction | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            64 * 1024,
            64 * 1024,
            0,
            null(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_handle(handle) })
}

fn connect_pipe(pipe: &File, helper: &OwnedHandle, deadline: Instant) -> Result<()> {
    let handle = pipe.as_raw_handle();
    loop {
        if unsafe { ConnectNamedPipe(handle, null_mut()) } != 0 {
            break;
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_PIPE_CONNECTED) => break,
            Some(ERROR_PIPE_LISTENING) => {}
            _ => return Err(error).wrap_err("Could not connect to the ETW helper"),
        }
        match unsafe { WaitForSingleObject(helper.as_raw_handle(), 20) } {
            WAIT_TIMEOUT if Instant::now() < deadline => {}
            WAIT_TIMEOUT => bail!("Timed out connecting to the ETW helper"),
            _ => bail!("ETW helper exited before connecting"),
        }
    }

    let mut client_pid = 0;
    if unsafe { GetNamedPipeClientProcessId(handle, &mut client_pid) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    if client_pid == 0 || client_pid != unsafe { GetProcessId(helper.as_raw_handle()) } {
        bail!("Unexpected process connected to the ETW pipe");
    }
    if unsafe { SetNamedPipeHandleState(handle, &PIPE_WAIT, null(), null()) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

fn open_pipe(pid: u32, purpose: &str, write: bool) -> Result<File> {
    let pipe = OpenOptions::new()
        .read(!write)
        .write(write)
        // The build process may identify the peer but cannot impersonate its elevated token.
        .security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION)
        .open(pipe_name(pid, purpose))?;
    let mut server_pid = 0;
    if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut server_pid) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    if server_pid != pid {
        bail!("Unexpected server for the ETW pipe");
    }
    Ok(pipe)
}

fn launch_elevated(arguments: &str) -> io::Result<OwnedHandle> {
    let exe = env::current_exe()?;
    let directory: Vec<_> = exe
        .parent()
        .unwrap()
        .as_os_str()
        .encode_wide()
        .chain([0])
        .collect();
    let exe: Vec<_> = exe.as_os_str().encode_wide().chain([0]).collect();
    let verb: Vec<_> = "runas".encode_utf16().chain([0]).collect();
    let args: Vec<_> = arguments.encode_utf16().chain([0]).collect();
    let mut info = SHELLEXECUTEINFOW {
        cbSize: size_of::<SHELLEXECUTEINFOW>() as u32,
        fMask: SEE_MASK_NOCLOSEPROCESS | SEE_MASK_NOASYNC,
        lpVerb: verb.as_ptr(),
        lpFile: exe.as_ptr(),
        lpParameters: args.as_ptr(),
        lpDirectory: directory.as_ptr(),
        nShow: SW_HIDE,
        ..Default::default()
    };
    if unsafe { ShellExecuteExW(&mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.hProcess.is_null() {
        return Err(io::Error::other(
            "Windows did not return the elevated Tuporc process handle",
        ));
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(info.hProcess) })
}

fn trace_name(pid: u32) -> String {
    format!("{TUPORC_TRACE_PREFIX}{pid}")
}

fn trace_owner(list_row: &str) -> Option<u32> {
    let name = list_row.split_whitespace().next()?;
    let suffix = name.strip_prefix(TUPORC_TRACE_PREFIX)?;
    let pid: u32 = suffix.parse().ok()?;
    (pid != 0 && name == trace_name(pid)).then_some(pid)
}

fn build_has_exited(pid: u32) -> Result<bool> {
    let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    if handle.is_null() {
        let error = io::Error::last_os_error();
        return match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_INVALID_PARAMETER) => Ok(true),
            Some(ERROR_ACCESS_DENIED) => Ok(false),
            _ => Err(error).wrap_err_with(|| format!("Could not check build process {pid}")),
        };
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    match unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        _ => Err(io::Error::last_os_error())
            .wrap_err_with(|| format!("Could not check build process {pid}")),
    }
}

fn logman(arguments: &[&str]) -> Result<Output> {
    let mut system_dir = [0; 260];
    let length =
        unsafe { GetSystemDirectoryW(system_dir.as_mut_ptr(), system_dir.len() as u32) } as usize;
    if length == 0 || length >= system_dir.len() {
        bail!("Could not locate the Windows system directory");
    }
    let directory = PathBuf::from(String::from_utf16(&system_dir[..length])?);
    Command::new(directory.join("logman.exe"))
        .args(arguments)
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .wrap_err("Could not run logman.exe")
}

fn logman_error(action: &str, result: &Output) -> Report {
    let details = String::from_utf8_lossy(&result.stdout);
    let stderr = String::from_utf8_lossy(&result.stderr);
    eyre!(
        "{action} failed ({}). {} {}",
        result.status,
        details.trim(),
        stderr.trim()
    )
}

pub(crate) fn stop_traces(build_pid: Option<u32>) -> Result<()> {
    if let Some(pid) = build_pid {
        if pid == 0 || !build_has_exited(pid)? {
            bail!("Build process {pid} is still active or its exit could not be verified");
        }
    }

    if !is_elevated()? {
        if let Some(pid) = build_pid {
            let query = logman(&["query", &trace_name(pid), "-ets"])?;
            if query.status.code() == Some(PLA_E_DCS_NOT_FOUND) {
                return Ok(());
            }
        }
        let arguments = match build_pid {
            Some(pid) => format!("stop-traces --build-pid {pid}"),
            None => "stop-traces".to_owned(),
        };
        let helper =
            launch_elevated(&arguments).wrap_err("Could not start elevated ETW cleanup")?;
        let mut exit_code = 0;
        if unsafe { WaitForSingleObject(helper.as_raw_handle(), INFINITE) } != WAIT_OBJECT_0
            || unsafe { GetExitCodeProcess(helper.as_raw_handle(), &mut exit_code) } == 0
        {
            return Err(io::Error::last_os_error())
                .wrap_err("Could not get the ETW cleanup result");
        }
        if exit_code != 0 {
            bail!("Elevated ETW cleanup exited with code {exit_code}");
        }
        return Ok(());
    }

    let pids = if let Some(pid) = build_pid {
        vec![pid]
    } else {
        let query = logman(&["query", "-ets"])?;
        if !query.status.success() {
            return Err(logman_error("Listing ETW sessions", &query));
        }
        String::from_utf8_lossy(&query.stdout)
            .lines()
            .filter_map(trace_owner)
            .collect()
    };

    let mut failures = Vec::new();
    for pid in pids {
        if !build_has_exited(pid)? {
            continue;
        }
        let name = trace_name(pid);
        let result = logman(&["stop", &name, "-ets"])?;
        if result.status.success() {
            println!("Stopped ETW trace {name}");
        } else if result.status.code() != Some(PLA_E_DCS_NOT_FOUND) {
            failures.push(logman_error(&format!("Stopping ETW trace {name}"), &result).to_string());
        }
    }
    if !failures.is_empty() {
        bail!("{}", failures.join("\n"));
    }
    Ok(())
}

pub(crate) fn require_unelevated() -> Result<()> {
    if is_elevated()? {
        bail!("Run Tuporc from a non-administrator terminal so build rules run without elevation");
    }
    Ok(())
}

fn is_elevated() -> io::Result<bool> {
    let mut token = null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut elevation = TOKEN_ELEVATION::default();
    let mut size = 0;
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenElevation,
            (&mut elevation as *mut TOKEN_ELEVATION).cast(),
            size_of::<TOKEN_ELEVATION>() as u32,
            &mut size,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(elevation.TokenIsElevated != 0)
}

type EventFields = (i64, i64, u8, String, u32);
type TraceMessage = std::result::Result<Option<EventFields>, String>;

fn event_fields(event: &EventHeader) -> EventFields {
    (
        (i64::from(event.get_process_id()) << 32) | i64::from(event.get_process_gen()),
        (i64::from(event.get_parent_process_id()) << 32)
            | i64::from(event.get_parent_process_gen()),
        event.get_event_type() as u8,
        event.get_file_path().clone(),
        event.get_child_cnt(),
    )
}

fn write_message(writer: &mut impl Write, message: TraceMessage) -> Result<()> {
    let fields = match message {
        Ok(event) => (event, None),
        Err(message) => (None, Some(message)),
    };
    serde_json::to_writer(&mut *writer, &fields)?;
    writer.write_all(b"\n")?;
    Ok(())
}

fn read_message(reader: &mut impl BufRead) -> Result<Option<EventHeader>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        bail!("ETW helper disconnected before finishing");
    }
    let (event, error): (Option<EventFields>, Option<String>) = serde_json::from_str(&line)?;
    if let Some(error) = error {
        bail!("{error}");
    }
    let Some((pid, parent, kind, path, children)) = event else {
        return Ok(None);
    };
    let kind = match kind {
        0 => EventType::Open,
        1 => EventType::Read,
        2 => EventType::Write,
        3 => EventType::ProcessCreation,
        4 => EventType::ProcessDeletion,
        5 => EventType::Delete,
        _ => bail!("Unknown ETW event type {kind}"),
    };
    Ok(Some(EventHeader::new(pid, parent, kind, path, children)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::System::Threading::PROCESS_QUERY_LIMITED_INFORMATION;

    #[test]
    fn cleanup_recognizes_only_tuporc_sessions_and_skips_live_builds() {
        assert_eq!(trace_owner(" n4r1b-tuporc-123  Trace  Running"), Some(123));
        assert_eq!(trace_owner(" n4r1b-trace-123  Trace  Running"), None);
        assert_eq!(trace_owner(" n4r1b-tuporc-123-extra  Trace  Running"), None);
        assert_eq!(trace_owner(" n4r1b-tuporc-0  Trace  Running"), None);
        assert!(!build_has_exited(std::process::id()).unwrap());
        assert!(stop_traces(Some(std::process::id())).is_err());
    }

    #[test]
    fn trace_pipes_wait_for_start_and_drain_after_stop() {
        let pid = std::process::id();
        let events = create_pipe(pid, "events", PIPE_ACCESS_DUPLEX).unwrap();
        let control = create_pipe(pid, "control", PIPE_ACCESS_OUTBOUND).unwrap();
        let process = unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
                0,
                pid,
            )
        };
        assert!(!process.is_null(), "{}", io::Error::last_os_error());
        let process = unsafe { OwnedHandle::from_raw_handle(process) };

        let peer = thread::spawn(move || -> Result<()> {
            let mut events = open_pipe(pid, "events", true)?;
            let mut control = open_pipe(pid, "control", false)?;
            let mut command = [0];
            control.read_exact(&mut command)?;
            assert_eq!(command, [START_TRACE]);
            write_message(&mut events, Ok(None))?;
            control.read_exact(&mut command)?;
            assert_eq!(command, [STOP_TRACE]);
            write_message(&mut events, Ok(Some((1 << 32, 0, 0, "file".into(), 0))))?;
            write_message(&mut events, Ok(None))
        });

        let (sender, receiver) = unbounded();
        let mut session = TraceSession::connect(sender, events, control, &process).unwrap();
        session.try_stop().unwrap();
        assert_eq!(receiver.recv().unwrap().get_file_path(), "file");
        assert!(receiver.recv().is_err());
        peer.join().unwrap().unwrap();
    }

    #[test]
    fn event_stream_retains_process_generations_and_reports_helper_failure() {
        let event = EventHeader::new(
            (42 << 32) | 3,
            (21 << 32) | 2,
            EventType::Write,
            "résumé.txt".into(),
            1,
        );
        let mut bytes = Vec::new();
        write_message(&mut bytes, Ok(None)).unwrap();
        write_message(&mut bytes, Ok(Some(event_fields(&event)))).unwrap();
        write_message(&mut bytes, Err("ETW startup failed".into())).unwrap();
        let mut input = bytes.as_slice();
        assert!(read_message(&mut input).unwrap().is_none());
        assert_eq!(
            event_fields(&read_message(&mut input).unwrap().unwrap()),
            event_fields(&event)
        );
        assert_eq!(
            read_message(&mut input).unwrap_err().to_string(),
            "ETW startup failed"
        );
        assert!(read_message(&mut input).is_err());
    }
}
