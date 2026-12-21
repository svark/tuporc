use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::mem::size_of;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam::channel::{bounded, unbounded, Sender};
use eyre::{bail, eyre, Context, Report, Result};
use tupetw::{DynDepTracker, EventHeader, EventType};
use windows::core::{w, Error as WinError, Owned, HRESULT, HSTRING, PCWSTR};
use windows::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, ERROR_PIPE_CONNECTED, ERROR_PIPE_LISTENING,
    HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows::Win32::Security::{GetTokenInformation, TokenElevation, TOKEN_ELEVATION, TOKEN_QUERY};
use windows::Win32::Storage::FileSystem::{
    FILE_FLAGS_AND_ATTRIBUTES, FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX,
    PIPE_ACCESS_OUTBOUND, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, GetNamedPipeClientProcessId, GetNamedPipeServerProcessId,
    SetNamedPipeHandleState, PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS, PIPE_WAIT,
};
use windows::Win32::System::SystemInformation::GetSystemDirectoryW;
use windows::Win32::System::Threading::{
    GetCurrentProcess, GetExitCodeProcess, OpenProcess, OpenProcessToken, WaitForSingleObject,
    CREATE_NO_WINDOW, INFINITE, PROCESS_SYNCHRONIZE,
};
use windows::Win32::UI::Shell::{
    ShellExecuteExW, SEE_MASK_NOASYNC, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW,
};
use windows::Win32::UI::WindowsAndMessaging::SW_HIDE;

mod daemon;
pub(crate) use daemon::{manage_daemon, trace_daemon, DaemonAction};

// Windows locks a running executable. Give background processes their own images.
pub(crate) fn stage_background_executable(
    exe: &Path,
    directory: &Path,
    prefix: &str,
) -> io::Result<PathBuf> {
    fs::create_dir_all(directory)?;
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(prefix) && name.ends_with(".exe"))
        {
            // An older process may still be exiting.
            let _ = fs::remove_file(path);
        }
    }

    let mut source = File::open(exe)?;
    let pid = std::process::id();
    let mut index = 0;
    loop {
        let path = directory.join(format!("{prefix}{pid}-{index}.exe"));
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut image) => {
                let copied = io::copy(&mut source, &mut image);
                drop(image);
                if let Err(error) = copied {
                    let _ = fs::remove_file(&path);
                    return Err(error);
                }
                return Ok(path);
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => index += 1,
            Err(error) => return Err(error),
        }
    }
}

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const TRACE_DRAIN_TIMEOUT_MS: u32 = 60_000;
const START_TRACE: u8 = 1;
const STOP_TRACE: u8 = 2;
const DAEMON_STATUS: u8 = 3;
const STOP_DAEMON: u8 = 4;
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
        let (session, _) =
            daemon::with_peer(Some(daemon::DEFAULT_IDLE_TIMEOUT), |peer_pid, helper| {
                Self::connect(sender, events, control, peer_pid, helper)
            })?
            .ok_or_else(|| eyre!("ETW daemon did not start"))?;
        Ok(session)
    }

    fn connect(
        sender: Sender<EventHeader>,
        events: File,
        mut control: File,
        peer_pid: u32,
        launched_process: Option<&Owned<HANDLE>>,
    ) -> Result<Self> {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        connect_pipe(&events, peer_pid, launched_process, deadline)?;
        connect_pipe(&control, peer_pid, launched_process, deadline)?;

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
            stop.wrap_err("Could not stop the ETW helper")?;
            let reader = self.reader.take().unwrap();
            let handle = HANDLE(reader.as_raw_handle() as isize);
            // The trace can fail to drain even after the compiler processes exit.
            match unsafe { WaitForSingleObject(handle, TRACE_DRAIN_TIMEOUT_MS) } {
                WAIT_OBJECT_0 => {}
                WAIT_TIMEOUT => bail!("Timed out after 60 seconds draining the ETW file I/O trace"),
                _ => {
                    return Err(WinError::from_win32())
                        .wrap_err("Could not wait for the ETW pipe reader")
                }
            }
            reader
                .join()
                .map_err(|_| eyre!("ETW pipe reader panicked"))??;
        }
        Ok(())
    }
}

fn trace_helper(pid: u32, connection: Option<File>, shutdown: &daemon::Shutdown) -> Result<()> {
    let events = open_pipe(pid, "events", true)?;
    let mut control = open_pipe(pid, "control", false)?;
    let mut command = [0];
    control.read_exact(&mut command)?;
    drop(connection);
    let mut events = BufWriter::new(events);
    if command[0] != START_TRACE || shutdown.requested() {
        let reply = match command[0] {
            STOP_DAEMON => shutdown
                .request_stop()
                .map(|()| None)
                .map_err(|err| err.to_string()),
            DAEMON_STATUS if !shutdown.requested() => Ok(None),
            DAEMON_STATUS | START_TRACE => Err("The ETW daemon is stopping".into()),
            _ => Err("Invalid ETW daemon request".into()),
        };
        write_message(&mut events, reply)?;
        return events.flush().map_err(Into::into);
    }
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

fn create_pipe(pid: u32, purpose: &str, direction: FILE_FLAGS_AND_ATTRIBUTES) -> io::Result<File> {
    let name = HSTRING::from(pipe_name(pid, purpose));
    // The default pipe DACL allows the creator and elevated administrators to connect.
    let handle = unsafe {
        CreateNamedPipeW(
            &name,
            direction | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            64 * 1024,
            64 * 1024,
            0,
            None,
        )
    };
    if handle.is_invalid() {
        return Err(WinError::from_win32().into());
    }
    Ok(unsafe { File::from_raw_handle(handle.0 as _) })
}

fn connect_pipe(
    pipe: &File,
    peer_pid: u32,
    launched_process: Option<&Owned<HANDLE>>,
    deadline: Instant,
) -> Result<()> {
    let handle = HANDLE(pipe.as_raw_handle() as isize);
    loop {
        match unsafe { ConnectNamedPipe(handle, None) } {
            Ok(()) => break,
            Err(error) if error.code() == HRESULT::from_win32(ERROR_PIPE_CONNECTED.0) => break,
            Err(error) if error.code() == HRESULT::from_win32(ERROR_PIPE_LISTENING.0) => {}
            Err(error) => return Err(error).wrap_err("Could not connect to the ETW helper"),
        }
        if Instant::now() >= deadline {
            bail!("Timed out connecting to the ETW daemon");
        }
        if let Some(process) = launched_process {
            if unsafe { WaitForSingleObject(**process, 20) } != WAIT_TIMEOUT {
                bail!("ETW daemon exited before connecting");
            }
        } else {
            thread::sleep(Duration::from_millis(20));
        }
    }

    let mut client_pid = 0;
    unsafe { GetNamedPipeClientProcessId(handle, &mut client_pid)? };
    if client_pid == 0 || client_pid != peer_pid {
        bail!("Unexpected process connected to the ETW pipe");
    }
    unsafe { SetNamedPipeHandleState(handle, Some(&PIPE_WAIT), None, None)? };
    Ok(())
}

fn open_pipe(pid: u32, purpose: &str, write: bool) -> Result<File> {
    let pipe = OpenOptions::new()
        .read(!write)
        .write(write)
        // The build process may identify the peer but cannot impersonate its elevated token.
        .security_qos_flags((SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION).0)
        .open(pipe_name(pid, purpose))?;
    let mut server_pid = 0;
    unsafe { GetNamedPipeServerProcessId(HANDLE(pipe.as_raw_handle() as isize), &mut server_pid)? };
    if server_pid != pid {
        bail!("Unexpected server for the ETW pipe");
    }
    Ok(pipe)
}

fn launch_elevated(exe: &Path, arguments: &str) -> io::Result<Owned<HANDLE>> {
    let directory = HSTRING::from(exe.parent().unwrap().as_os_str());
    let exe = HSTRING::from(exe.as_os_str());
    let args = HSTRING::from(arguments);
    let mut info = SHELLEXECUTEINFOW {
        cbSize: size_of::<SHELLEXECUTEINFOW>() as u32,
        fMask: SEE_MASK_NOCLOSEPROCESS | SEE_MASK_NOASYNC,
        lpVerb: w!("runas"),
        lpFile: PCWSTR(exe.as_ptr()),
        lpParameters: PCWSTR(args.as_ptr()),
        lpDirectory: PCWSTR(directory.as_ptr()),
        nShow: SW_HIDE.0,
        ..Default::default()
    };
    unsafe { ShellExecuteExW(&mut info)? };
    if info.hProcess.is_invalid() {
        return Err(io::Error::other(
            "Windows did not return the elevated Tuporc process handle",
        ));
    }
    Ok(unsafe { Owned::new(info.hProcess) })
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
    let handle = match unsafe { OpenProcess(PROCESS_SYNCHRONIZE, false, pid) } {
        Ok(handle) => unsafe { Owned::new(handle) },
        Err(error) if error.code() == HRESULT::from_win32(ERROR_INVALID_PARAMETER.0) => {
            return Ok(true)
        }
        Err(error) if error.code() == HRESULT::from_win32(ERROR_ACCESS_DENIED.0) => {
            return Ok(false)
        }
        Err(error) => {
            return Err(error).wrap_err_with(|| format!("Could not check build process {pid}"))
        }
    };
    match unsafe { WaitForSingleObject(*handle, 0) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        _ => Err(WinError::from_win32())
            .wrap_err_with(|| format!("Could not check build process {pid}")),
    }
}

fn logman(arguments: &[&str]) -> Result<Output> {
    let mut system_dir = [0; 260];
    let length = unsafe { GetSystemDirectoryW(Some(&mut system_dir)) } as usize;
    if length == 0 || length >= system_dir.len() {
        bail!("Could not locate the Windows system directory");
    }
    let directory = PathBuf::from(String::from_utf16(&system_dir[..length])?);
    Command::new(directory.join("logman.exe"))
        .args(arguments)
        .creation_flags(CREATE_NO_WINDOW.0)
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

fn elevated_trace_cleanup(build_pid: Option<u32>) -> Result<()> {
    let arguments = match build_pid {
        Some(pid) => format!("stop-traces --build-pid {pid}"),
        None => "stop-traces".to_owned(),
    };
    let helper = launch_elevated(&env::current_exe()?, &arguments)
        .wrap_err("Could not start elevated ETW cleanup")?;
    let mut exit_code = 0;
    if unsafe { WaitForSingleObject(*helper, INFINITE) } != WAIT_OBJECT_0 {
        return Err(WinError::from_win32()).wrap_err("Could not wait for ETW cleanup");
    }
    unsafe { GetExitCodeProcess(*helper, &mut exit_code) }
        .wrap_err("Could not get the ETW cleanup result")?;
    if exit_code != 0 {
        bail!("Elevated ETW cleanup exited with code {exit_code}");
    }
    Ok(())
}

pub(crate) fn stop_traces(build_pid: Option<u32>) -> Result<()> {
    if let Some(pid) = build_pid {
        if pid == 0 || !build_has_exited(pid)? {
            bail!("Build process {pid} is still active or its exit could not be verified");
        }
    }

    let pids = if let Some(pid) = build_pid {
        vec![pid]
    } else {
        if !is_elevated()? {
            return elevated_trace_cleanup(None);
        }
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
            let access_denied = HRESULT::from_win32(ERROR_ACCESS_DENIED.0).0;
            if build_pid.is_some()
                && matches!(result.status.code(), Some(code) if code == access_denied || code == ERROR_ACCESS_DENIED.0 as i32)
                && !is_elevated()?
            {
                return elevated_trace_cleanup(build_pid);
            }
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

fn process_token(process: HANDLE) -> windows::core::Result<Owned<HANDLE>> {
    let mut token = HANDLE::default();
    unsafe {
        OpenProcessToken(process, TOKEN_QUERY, &mut token)?;
        Ok(Owned::new(token))
    }
}

fn is_elevated() -> io::Result<bool> {
    let token = process_token(unsafe { GetCurrentProcess() })?;
    let mut elevation = TOKEN_ELEVATION::default();
    let mut size = 0;
    unsafe {
        GetTokenInformation(
            *token,
            TokenElevation,
            Some(std::ptr::from_mut(&mut elevation).cast()),
            size_of::<TOKEN_ELEVATION>() as u32,
            &mut size,
        )?;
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
        6 => EventType::MapFile,
        7 => EventType::CreateOrOverwrite,
        8 => EventType::DirectoryEnumeration,
        _ => bail!("Unknown ETW event type {kind}"),
    };
    Ok(Some(EventHeader::new(pid, parent, kind, path, children)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows::Win32::System::Threading::PROCESS_QUERY_LIMITED_INFORMATION;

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
                false,
                pid,
            )
        }
        .unwrap();
        let process = unsafe { Owned::new(process) };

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
        let mut session =
            TraceSession::connect(sender, events, control, pid, Some(&process)).unwrap();
        session.try_stop().unwrap();
        assert_eq!(receiver.recv().unwrap().get_file_path(), "file");
        assert!(receiver.recv().is_err());
        peer.join().unwrap().unwrap();
        daemon_control_commands_respond_without_starting_etw();
    }

    fn daemon_control_commands_respond_without_starting_etw() {
        let pid = std::process::id();
        let shutdown = daemon::Shutdown::default();
        for command in [DAEMON_STATUS, STOP_DAEMON, DAEMON_STATUS, START_TRACE] {
            let events = create_pipe(pid, "events", PIPE_ACCESS_DUPLEX).unwrap();
            let mut control = create_pipe(pid, "control", PIPE_ACCESS_OUTBOUND).unwrap();
            thread::scope(|scope| {
                let peer = scope.spawn(|| trace_helper(pid, None, &shutdown));
                if command == STOP_DAEMON {
                    scope.spawn(|| {
                        while !shutdown.requested() {
                            thread::yield_now();
                        }
                        shutdown.listener_closed();
                    });
                }
                let deadline = Instant::now() + STARTUP_TIMEOUT;
                connect_pipe(&events, pid, None, deadline).unwrap();
                connect_pipe(&control, pid, None, deadline).unwrap();
                control.write_all(&[command]).unwrap();
                let reply = read_message(&mut BufReader::new(events));
                if matches!(command, DAEMON_STATUS | START_TRACE) && shutdown.requested() {
                    assert!(reply.unwrap_err().to_string().contains("stopping"));
                } else {
                    assert!(reply.unwrap().is_none());
                }
                peer.join().unwrap().unwrap();
            });
            if command == STOP_DAEMON {
                assert!(shutdown.requested());
            }
        }
    }

    #[test]
    fn directory_enumerations_survive_the_helper_protocol() {
        let event = EventHeader::new(
            42,
            21,
            EventType::DirectoryEnumeration,
            "src/icons".into(),
            0,
        );
        let mut bytes = Vec::new();
        write_message(&mut bytes, Ok(Some(event_fields(&event)))).unwrap();
        let decoded = read_message(&mut bytes.as_slice()).unwrap().unwrap();
        assert_eq!(event_fields(&decoded), event_fields(&event));
    }

    #[test]
    fn event_stream_retains_process_generations_and_reports_helper_failure() {
        let event = EventHeader::new(
            (42 << 32) | 3,
            (21 << 32) | 2,
            EventType::CreateOrOverwrite,
            "rÃƒÂ©sumÃƒÂ©.txt".into(),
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
