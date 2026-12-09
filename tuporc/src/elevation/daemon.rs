use super::{
    connect_pipe, create_pipe, is_elevated, launch_elevated, process_token, read_message,
    trace_helper, DAEMON_STATUS, STARTUP_TIMEOUT, STOP_DAEMON,
};

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Write};
use std::mem::size_of;
use std::num::NonZeroU32;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use eyre::{bail, Context, Result};
use windows::core::{Error as WinError, Owned, HRESULT, HSTRING, PWSTR};
use windows::Win32::Foundation::{
    ERROR_FILE_NOT_FOUND, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED,
    ERROR_PIPE_LISTENING, ERROR_SUCCESS, HANDLE, HLOCAL, PSID, WAIT_ABANDONED, WAIT_OBJECT_0,
    WAIT_TIMEOUT,
};
use windows::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SDDL_REVISION_1, SE_KERNEL_OBJECT,
};
use windows::Win32::Security::{
    GetTokenInformation, TokenLogonSid, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR,
    SECURITY_ATTRIBUTES, TOKEN_GROUPS,
};
use windows::Win32::Storage::FileSystem::{
    FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX, PIPE_ACCESS_OUTBOUND,
    SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
    GetNamedPipeServerProcessId, PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS, PIPE_UNLIMITED_INSTANCES,
};
use windows::Win32::System::Threading::{
    CreateMutexW, GetCurrentProcess, GetProcessId, OpenProcess, ReleaseMutex, WaitForSingleObject,
    INFINITE, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
};

pub(super) const DEFAULT_IDLE_TIMEOUT: u32 = 2 * 60 * 60;
const MAX_ACTIVE_CLIENTS: usize = 8;
const ADMINISTRATORS_SID: &str = "S-1-5-32-544";
const STOP_REQUESTED: u8 = 1;
const LISTENER_CLOSED: u8 = 2;

#[derive(Default)]
pub(super) struct Shutdown(AtomicU8);

impl Shutdown {
    pub(super) fn requested(&self) -> bool {
        self.0.load(Ordering::Acquire) != 0
    }

    pub(super) fn listener_closed(&self) {
        self.0.store(LISTENER_CLOSED, Ordering::Release);
    }

    pub(super) fn request_stop(&self) -> Result<()> {
        let _ = self
            .0
            .compare_exchange(0, STOP_REQUESTED, Ordering::AcqRel, Ordering::Acquire);
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        while self.0.load(Ordering::Acquire) != LISTENER_CLOSED {
            if Instant::now() >= deadline {
                bail!("Timed out waiting for the ETW daemon to stop accepting builds");
            }
            thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }
}

fn sid_string(sid: PSID) -> Result<String> {
    let mut text = PWSTR::null();
    unsafe { ConvertSidToStringSidW(sid, &mut text)? };
    let _allocation = unsafe { Owned::new(HLOCAL(text.0.cast())) };
    Ok(unsafe { text.to_string()? })
}

fn logon_sid(process: HANDLE) -> Result<String> {
    let token = process_token(process)?;
    // TokenLogonSid returns one TOKEN_GROUPS entry and its SID. Align the buffer for the header.
    let mut buffer = [0usize; 128 / size_of::<usize>()];
    let mut returned = 0;
    unsafe {
        GetTokenInformation(
            *token,
            TokenLogonSid,
            Some(buffer.as_mut_ptr().cast()),
            size_of::<[usize; 128 / size_of::<usize>()]>() as u32,
            &mut returned,
        )
    }
    .wrap_err("Could not read the Windows logon SID")?;
    let group = unsafe { &*buffer.as_ptr().cast::<TOKEN_GROUPS>() };
    if group.GroupCount != 1 || group.Groups[0].Sid.is_invalid() {
        bail!("Windows did not return a logon SID");
    }
    sid_string(group.Groups[0].Sid)
}

fn daemon_name(sign_in: &str) -> String {
    format!(r"\\.\pipe\tuporc-etw-daemon-v2-{sign_in}")
}

struct StartupLock(Owned<HANDLE>);

impl StartupLock {
    fn acquire(sign_in: &str) -> Result<Self> {
        let name = HSTRING::from(format!(r"Local\tuporc-etw-start-v1-{sign_in}"));
        let mutex = unsafe { Owned::new(CreateMutexW(None, false, &name)?) };
        match unsafe { WaitForSingleObject(*mutex, INFINITE) } {
            WAIT_OBJECT_0 | WAIT_ABANDONED => Ok(Self(mutex)),
            _ => Err(WinError::from_win32()).wrap_err("Could not lock ETW daemon startup"),
        }
    }
}

impl Drop for StartupLock {
    fn drop(&mut self) {
        let _ = unsafe { ReleaseMutex(*self.0) };
    }
}

fn connect(sign_in: &str) -> Result<Option<File>> {
    let name = daemon_name(sign_in);
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        match OpenOptions::new()
            .read(true)
            .security_qos_flags((SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION).0)
            .open(&name)
        {
            Ok(pipe) => {
                if pipe_owner(&pipe)? != ADMINISTRATORS_SID {
                    bail!("An untrusted process owns the Tuporc ETW daemon pipe");
                }
                return Ok(Some(pipe));
            }
            Err(error) if error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND.0 as i32) => {
                return Ok(None);
            }
            Err(error)
                if error.raw_os_error() == Some(ERROR_PIPE_BUSY.0 as i32)
                    && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(50));
            }
            Err(error) => return Err(error).wrap_err("Could not connect to the ETW daemon"),
        }
    }
}

fn server_pid(pipe: &File) -> Result<u32> {
    let mut pid = 0;
    unsafe { GetNamedPipeServerProcessId(pipe_handle(pipe), &mut pid)? };
    if pid == 0 {
        bail!("Windows did not identify the ETW daemon process");
    }
    Ok(pid)
}

fn pipe_handle(pipe: &File) -> HANDLE {
    HANDLE(pipe.as_raw_handle() as isize)
}

fn pipe_owner(pipe: &File) -> Result<String> {
    let mut owner = PSID::default();
    let mut descriptor = PSECURITY_DESCRIPTOR::default();
    let status = unsafe {
        GetSecurityInfo(
            pipe_handle(pipe),
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            Some(&mut owner),
            None,
            None,
            None,
            Some(&mut descriptor),
        )
    };
    if status != ERROR_SUCCESS {
        return Err(WinError::from(HRESULT::from_win32(status.0)))
            .wrap_err("Could not verify the ETW daemon pipe owner");
    }
    let _allocation = unsafe { Owned::new(HLOCAL(descriptor.0)) };
    sid_string(owner)
}

fn create_listener(name: &HSTRING, attributes: &SECURITY_ATTRIBUTES, first: bool) -> Result<File> {
    let flags = if first {
        PIPE_ACCESS_OUTBOUND | FILE_FLAG_FIRST_PIPE_INSTANCE
    } else {
        PIPE_ACCESS_OUTBOUND
    };
    let pipe = unsafe {
        CreateNamedPipeW(
            name,
            flags,
            PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES,
            0,
            0,
            0,
            Some(attributes),
        )
    };
    if pipe.is_invalid() {
        return Err(WinError::from_win32()).wrap_err("Could not publish the ETW daemon pipe");
    }
    Ok(unsafe { File::from_raw_handle(pipe.0 as _) })
}

fn accept(listener: &File) -> Result<Option<u32>> {
    let pipe = pipe_handle(listener);
    match unsafe { ConnectNamedPipe(pipe, None) } {
        Ok(()) => {}
        Err(error) if error.code() == HRESULT::from_win32(ERROR_PIPE_CONNECTED.0) => {}
        Err(error) if error.code() == HRESULT::from_win32(ERROR_PIPE_LISTENING.0) => {
            return Ok(None)
        }
        Err(error) if error.code() == HRESULT::from_win32(ERROR_NO_DATA.0) => {
            let _ = unsafe { DisconnectNamedPipe(pipe) };
            return Ok(None);
        }
        Err(error) => return Err(error).wrap_err("Could not accept an ETW request"),
    }
    let mut pid = 0;
    if unsafe { GetNamedPipeClientProcessId(pipe, &mut pid) }.is_err() {
        // The client can disconnect between connecting and the PID lookup.
        let _ = unsafe { DisconnectNamedPipe(pipe) };
        return Ok(None);
    }
    Ok(Some(pid))
}

fn build_process(pid: u32) -> Result<Owned<HANDLE>> {
    Ok(unsafe {
        Owned::new(OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            false,
            pid,
        )?)
    })
}

fn trace_client(
    pid: u32,
    process: Owned<HANDLE>,
    connection: Option<File>,
    shutdown: Arc<Shutdown>,
) -> JoinHandle<()> {
    thread::spawn(move || {
        let result = trace_helper(pid, connection, &shutdown);
        drop(process);
        if let Err(error) = result {
            log::debug!("ETW client {pid} exited: {error:#}");
        }
    })
}

// Windows locks a running image. Give the daemon its own file beside the build.
fn stage_daemon(exe: &Path, sign_in: &str) -> io::Result<PathBuf> {
    let directory = exe.with_file_name("etw-daemon").join(sign_in);
    fs::create_dir_all(&directory)?;
    for entry in fs::read_dir(&directory)? {
        let path = entry?.path();
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("tuporc-etw-daemon-") && name.ends_with(".exe"))
        {
            // An older daemon may still be draining active sessions.
            let _ = fs::remove_file(path);
        }
    }

    let mut source = File::open(exe)?;
    let pid = std::process::id();
    let mut index = 0;
    loop {
        let path = directory.join(format!("tuporc-etw-daemon-{pid}-{index}.exe"));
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

pub(super) fn with_peer<T>(
    idle_timeout: Option<u32>,
    request: impl FnOnce(u32, Option<&Owned<HANDLE>>) -> Result<T>,
) -> Result<Option<(T, bool)>> {
    let sign_in = logon_sid(unsafe { GetCurrentProcess() })?;
    let _startup = idle_timeout
        .map(|_| StartupLock::acquire(&sign_in))
        .transpose()?;
    if let Some(connection) = connect(&sign_in)? {
        return Ok(Some((request(server_pid(&connection)?, None)?, false)));
    }
    let Some(idle_timeout) = idle_timeout else {
        return Ok(None);
    };
    let pid = std::process::id();
    let exe = stage_daemon(&std::env::current_exe()?, &sign_in)
        .wrap_err("Could not stage the ETW daemon executable")?;
    let helper = launch_elevated(&exe, &format!("--trace-helper {pid}:{idle_timeout}"))
        .inspect_err(|_| {
            let _ = fs::remove_file(&exe);
        })
        .wrap_err("Could not start the elevated ETW daemon")?;
    Ok(Some((
        request(unsafe { GetProcessId(*helper) }, Some(&helper))?,
        true,
    )))
}

#[derive(clap::Subcommand)]
pub(crate) enum DaemonAction {
    /// Show whether the daemon for this Windows sign-in is running.
    Status,
    /// Stop the daemon after active builds finish.
    Stop,
    /// Start the daemon before a build needs tracing.
    Start {
        /// Idle timeout in seconds for a newly started daemon (default: 7200).
        #[arg(long)]
        idle_timeout: Option<NonZeroU32>,
    },
}

pub(crate) fn manage_daemon(action: DaemonAction) -> Result<()> {
    let (command, start_with_timeout) = match action {
        DaemonAction::Status => (DAEMON_STATUS, None),
        DaemonAction::Stop => (STOP_DAEMON, None),
        DaemonAction::Start { idle_timeout } => (
            DAEMON_STATUS,
            Some(idle_timeout.map_or(DEFAULT_IDLE_TIMEOUT, NonZeroU32::get)),
        ),
    };
    let pid = std::process::id();
    let events = create_pipe(pid, "events", PIPE_ACCESS_DUPLEX)?;
    let mut control = create_pipe(pid, "control", PIPE_ACCESS_OUTBOUND)?;
    let result = with_peer(start_with_timeout, |peer_pid, launched| {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        connect_pipe(&events, peer_pid, launched, deadline)?;
        connect_pipe(&control, peer_pid, launched, deadline)?;
        control.write_all(&[command])?;
        if read_message(&mut BufReader::new(events))?.is_some() {
            bail!("Unexpected trace event in the daemon response");
        }
        Ok(peer_pid)
    })?;

    match (action, result) {
        (_, None) => println!("ETW daemon is not running."),
        (DaemonAction::Stop, Some((pid, _))) => {
            println!("Stop requested for ETW daemon (PID {pid}). Active builds can finish.");
        }
        (DaemonAction::Start { .. }, Some((pid, true))) => {
            let seconds = start_with_timeout.unwrap();
            println!("ETW daemon started (PID {pid}, idle timeout {seconds}s).");
        }
        (DaemonAction::Start { .. }, Some((pid, false))) => {
            println!("ETW daemon is already running (PID {pid}) with its existing timeout.");
        }
        (DaemonAction::Status, Some((pid, _))) => println!("ETW daemon is running (PID {pid})."),
    }
    Ok(())
}

pub(crate) fn trace_daemon(bootstrap: &str) -> Result<()> {
    let (pid, idle_timeout) = match bootstrap.split_once(':') {
        Some((pid, timeout)) => {
            let seconds: NonZeroU32 = timeout
                .parse()
                .wrap_err("Invalid ETW daemon idle timeout")?;
            (pid, seconds.get())
        }
        None => (bootstrap, DEFAULT_IDLE_TIMEOUT),
    };
    let initial_pid: u32 = pid.parse().wrap_err("Invalid ETW daemon bootstrap PID")?;
    let idle_timeout = Duration::from_secs(u64::from(idle_timeout));
    if !is_elevated()? {
        bail!("The ETW daemon must be launched elevated");
    }
    let initial_process = build_process(initial_pid)?;
    let sign_in = logon_sid(*initial_process)?;
    let name = HSTRING::from(daemon_name(&sign_in));
    // Users in this logon can connect and read attributes, but they cannot create pipe instances.
    let sddl = HSTRING::from(format!(
        "O:BAD:P(A;;GA;;;BA)(A;;GA;;;SY)(A;;GR;;;{sign_in})"
    ));
    let mut descriptor = PSECURITY_DESCRIPTOR::default();
    unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            &sddl,
            SDDL_REVISION_1,
            &mut descriptor,
            None,
        )?
    };
    let _allocation = unsafe { Owned::new(HLOCAL(descriptor.0)) };
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        ..Default::default()
    };
    let mut listener = create_listener(&name, &attributes, true)?;
    let shutdown = Arc::new(Shutdown::default());
    let mut builds = vec![trace_client(
        initial_pid,
        initial_process,
        None,
        shutdown.clone(),
    )];
    let mut last_active = Instant::now();

    while !shutdown.requested() {
        builds.retain(|build| !build.is_finished());
        if !builds.is_empty() {
            last_active = Instant::now();
        }
        if builds.len() < MAX_ACTIVE_CLIENTS {
            if let Some(pid) = accept(&listener)? {
                let next = create_listener(&name, &attributes, false)?;
                let connection = std::mem::replace(&mut listener, next);
                if let Ok(process) = build_process(pid) {
                    if unsafe { WaitForSingleObject(*process, 0) } == WAIT_TIMEOUT
                        && logon_sid(*process).is_ok_and(|sid| sid == sign_in)
                    {
                        builds.push(trace_client(
                            pid,
                            process,
                            Some(connection),
                            shutdown.clone(),
                        ));
                    }
                }
                last_active = Instant::now();
                continue;
            }
        }
        if last_active.elapsed() >= idle_timeout {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    drop(listener);
    shutdown.listener_closed();
    for build in builds {
        let _ = build.join();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn logon_endpoint_is_scoped_and_ignores_missing_daemon() {
        let sid = logon_sid(unsafe { GetCurrentProcess() }).unwrap();
        assert!(sid.starts_with("S-1-5-5-"));
        assert!(daemon_name(&sid).ends_with(&sid));
        assert!(connect(&format!("{sid}-test-{}", std::process::id()))
            .unwrap()
            .is_none());
    }

    #[test]
    fn daemon_image_can_stay_locked_across_tuporc_rebuilds() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("tuporc-etw-stage-test-{nonce}"));
        fs::create_dir(&directory).unwrap();
        let exe = directory.join("tuporc.exe");
        fs::write(&exe, b"first build").unwrap();
        let first = stage_daemon(&exe, "test-sign-in").unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&first)
            .unwrap();

        fs::write(&exe, b"second build").unwrap();
        let second = stage_daemon(&exe, "test-sign-in").unwrap();
        assert_ne!(first, second);
        assert_eq!(fs::read(&second).unwrap(), b"second build");
        drop(lock);
        assert_eq!(fs::read(&first).unwrap(), b"first build");

        let third = stage_daemon(&exe, "test-sign-in").unwrap();
        assert!(!second.exists());
        fs::remove_file(third).unwrap();
        fs::remove_file(exe).unwrap();
        fs::remove_dir(directory.join("etw-daemon").join("test-sign-in")).unwrap();
        fs::remove_dir(directory.join("etw-daemon")).unwrap();
        fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn reconnecting_to_the_listener_reports_the_client_pid_each_time() {
        let name = format!(r"\\.\pipe\tuporc-etw-daemon-test-{}", std::process::id());
        let wide_name = HSTRING::from(&name);
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            ..Default::default()
        };
        let mut listener = create_listener(&wide_name, &attributes, true).unwrap();
        for _ in 0..2 {
            assert_eq!(accept(&listener).unwrap(), None);
            let client = OpenOptions::new().read(true).open(&name).unwrap();
            assert!(pipe_owner(&client).unwrap().starts_with("S-1-"));
            assert_eq!(server_pid(&client).unwrap(), std::process::id());
            assert_eq!(accept(&listener).unwrap(), Some(std::process::id()));
            listener = create_listener(&wide_name, &attributes, false).unwrap();
            drop(client);
        }
    }
}
