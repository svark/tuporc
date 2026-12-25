//! Local broker for unprivileged build processes. The daemon receives the trace
//! root from the kernel's socket credentials and never executes client commands.
use super::{decode, DynDepTracker};
use crate::{EventHeader, EventType, TraceError};
use crossbeam_channel::{bounded, Receiver, Sender};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DIRECTORY: &str = "/run/tuporc-trace";
const TRACE: u8 = 1;
const STATUS: u8 = 2;
const STOP: u8 = 3;
const TRACE_EXCLUSIVE_FILES: u8 = 4;
const OK: u8 = 0;
const EVENT: u8 = 1;
const ERROR: u8 = 2;
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_FRAME: usize = 64 * 1024;
const MAX_SESSIONS: usize = 16;

pub(super) fn effective_uid() -> u32 {
    // SAFETY: geteuid has no arguments or memory effects in the caller.
    unsafe { libc::geteuid() }
}

fn socket_path(uid: u32) -> PathBuf {
    Path::new(DIRECTORY).join(format!("{uid}.sock"))
}

fn peer(stream: &UnixStream) -> io::Result<libc::ucred> {
    let mut credentials = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut size = std::mem::size_of_val(&credentials) as libc::socklen_t;
    // SAFETY: both output pointers remain valid for the call at the given size.
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut credentials as *mut libc::ucred).cast(),
            &mut size,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(credentials)
}

fn peer_pidfd(stream: &UnixStream) -> io::Result<OwnedFd> {
    let mut fd: libc::c_int = -1;
    let mut size = std::mem::size_of_val(&fd) as libc::socklen_t;
    // SAFETY: the kernel writes one fresh descriptor on success.
    let status = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERPIDFD,
            (&mut fd as *mut libc::c_int).cast(),
            &mut size,
        )
    };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: on success, SO_PEERPIDFD transfers ownership of the descriptor to us.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

pub(super) fn poll_readable(fds: &mut [libc::pollfd], timeout: i32) -> io::Result<()> {
    loop {
        // SAFETY: poll reads and updates exactly the supplied descriptor array.
        if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, timeout) } >= 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

pub(super) fn pollfd(file: &impl AsRawFd) -> libc::pollfd {
    libc::pollfd {
        fd: file.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    }
}

fn peer_exited(pidfd: &OwnedFd) -> io::Result<bool> {
    let mut fd = [pollfd(pidfd)];
    poll_readable(&mut fd, 0)?;
    Ok(fd[0].revents != 0)
}

pub(super) fn connect() -> Result<Option<UnixStream>, TraceError> {
    let uid = effective_uid();
    if uid == 0 {
        return Ok(None);
    }
    match UnixStream::connect(socket_path(uid)) {
        Ok(stream) => {
            if peer(&stream)?.uid != 0 {
                return Err(TraceError::backend("unexpected Tuporc tracing daemon UID"));
            }
            stream.set_read_timeout(Some(IO_TIMEOUT))?;
            stream.set_write_timeout(Some(IO_TIMEOUT))?;
            Ok(Some(stream))
        }
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(TraceError::backend(format!(
            "cannot connect to the Tuporc tracing daemon: {error}"
        ))),
    }
}

fn write_frame(writer: &mut impl Write, kind: u8, data: &[u8]) -> io::Result<()> {
    writer.write_all(&[kind])?;
    writer.write_all(&(data.len() as u32).to_ne_bytes())?;
    writer.write_all(data)
}

fn read_frame(reader: &mut impl Read) -> Result<(u8, Vec<u8>), TraceError> {
    let mut header = [0; 5];
    reader
        .read_exact(&mut header)
        .map_err(TraceError::backend)?;
    let size = u32::from_ne_bytes(header[1..].try_into().unwrap()) as usize;
    if size > MAX_FRAME {
        return Err(TraceError::backend("oversized tracing daemon response"));
    }
    let mut data = vec![0; size];
    reader.read_exact(&mut data).map_err(TraceError::backend)?;
    if header[0] == ERROR {
        return Err(TraceError::backend(String::from_utf8_lossy(&data)));
    }
    Ok((header[0], data))
}

fn expect_ok(reader: &mut impl Read) -> Result<(), TraceError> {
    match read_frame(reader)? {
        (OK, data) if data.is_empty() => Ok(()),
        _ => Err(TraceError::backend("invalid tracing daemon response")),
    }
}

fn reply(writer: &mut impl Write, result: Result<(), TraceError>) -> io::Result<()> {
    match result {
        Ok(()) => write_frame(writer, OK, &[])?,
        Err(error) => {
            let message = error.to_string();
            write_frame(
                writer,
                ERROR,
                &message.as_bytes()[..message.len().min(MAX_FRAME)],
            )?;
        }
    }
    writer.flush()
}

fn read_events(
    mut stream: BufReader<UnixStream>,
    sender: Sender<EventHeader>,
) -> Result<(), TraceError> {
    loop {
        match read_frame(&mut stream)? {
            (OK, data) if data.is_empty() => return Ok(()),
            (EVENT, data) => sender.send(decode(&data)?).map_err(TraceError::backend)?,
            _ => return Err(TraceError::backend("invalid tracing daemon event")),
        }
    }
}

pub(super) struct RemoteSession {
    control: UnixStream,
    completed: Receiver<Result<(), TraceError>>,
}

impl RemoteSession {
    pub(super) fn start(
        mut control: UnixStream,
        sender: Sender<EventHeader>,
    ) -> Result<Self, TraceError> {
        let mut reader = BufReader::new(control.try_clone()?);
        control.write_all(&[TRACE_EXCLUSIVE_FILES])?;
        expect_ok(&mut reader)?;
        reader.get_ref().set_read_timeout(None)?;
        let (done, completed) = bounded(1);
        thread::Builder::new()
            .name("tupetw-daemon-reader".into())
            .spawn(move || {
                let _ = done.send(read_events(reader, sender));
            })?;
        Ok(Self { control, completed })
    }

    pub(super) fn stop(self) -> Result<(), TraceError> {
        let _ = self.control.shutdown(Shutdown::Write);
        let result = self.completed.recv_timeout(IO_TIMEOUT);
        let _ = self.control.shutdown(Shutdown::Both);
        result.map_err(TraceError::backend)?
    }
}

fn write_event(
    writer: &mut impl Write,
    event: &EventHeader,
    frame: &mut Vec<u8>,
    exclusive_files: bool,
) -> io::Result<()> {
    let kind = match (event.get_event_type(), exclusive_files) {
        (EventType::ExclusiveUnlink, false) => return Ok(()),
        (EventType::ExclusiveCreate, false) => EventType::Write,
        (kind, _) => kind,
    };
    let path = event.get_path().as_os_str().as_bytes();
    let length = if path.is_empty() { 0 } else { path.len() + 1 };
    frame.clear();
    for value in [event.process_id, event.parent_process_id] {
        frame.extend(value.to_ne_bytes());
    }
    for value in [kind as u32, event.child_count, length as u32, 0] {
        frame.extend(value.to_ne_bytes());
    }
    if length != 0 {
        frame.extend(path);
        frame.push(0);
    }
    write_frame(writer, EVENT, frame)
}

fn trace(
    mut control: UnixStream,
    pid: u32,
    lifetime: Arc<OwnedFd>,
    exclusive_files: bool,
) -> Result<(), TraceError> {
    let mut writer = BufWriter::new(control.try_clone()?);
    let (sender, events) = bounded(8192);
    let mut tracker = DynDepTracker::build(pid, sender);
    let ready = tracker.start_local().and_then(|()| {
        if peer_exited(&lifetime)? {
            return Err(TraceError::backend("trace client exited during startup"));
        }
        control.set_read_timeout(None)?;
        Ok(())
    });
    if ready.is_err() {
        drop(events);
        return Ok(reply(&mut writer, ready)?);
    }
    if let Err(error) = reply(&mut writer, Ok(())) {
        drop(events);
        return Err(error.into());
    }
    let writer_lifetime = Arc::clone(&lifetime);
    let writer = thread::Builder::new()
        .name("tupetw-daemon-writer".into())
        .spawn(move || {
            let mut frame = Vec::new();
            while let Ok(first) = events.recv() {
                let mut batch = std::iter::once(first).chain(events.try_iter().take(255));
                let written = batch
                    .try_for_each(|event| {
                        // The numeric root PID can be reused. Check the original process's
                        // lifetime before relaying each event.
                        if peer_exited(&writer_lifetime)? {
                            return Err(io::Error::new(
                                io::ErrorKind::BrokenPipe,
                                "trace client exited",
                            ));
                        }
                        write_event(&mut writer, &event, &mut frame, exclusive_files)
                    })
                    .and_then(|()| writer.flush());
                if let Err(error) = written {
                    let _ = writer.get_ref().shutdown(Shutdown::Both);
                    return Err(error);
                }
            }
            Ok(writer)
        })?;
    // A client half-closes after its last child, or closes entirely if it exits.
    let mut fds = [pollfd(&control), pollfd(&*lifetime)];
    let request = poll_readable(&mut fds, -1).and_then(|()| {
        if fds[1].revents != 0 {
            let _ = control.shutdown(Shutdown::Both);
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "trace client exited",
            ));
        }
        control.read(&mut [0])
    });
    let stopped = tracker.try_stop();
    drop(tracker);
    let mut writer = writer
        .join()
        .map_err(|_| TraceError::backend("trace writer panicked"))??;
    if request? != 0 {
        return Ok(reply(
            &mut writer,
            Err(TraceError::backend("invalid trace control request")),
        )?);
    }
    Ok(reply(&mut writer, stopped)?)
}

fn serve_client(mut client: UnixStream, uid: u32, stopping: &AtomicBool) -> Result<(), TraceError> {
    let credentials = peer(&client)?;
    if credentials.uid != uid || credentials.pid <= 0 {
        return Err(TraceError::backend("unauthorized tracing daemon client"));
    }
    client.set_read_timeout(Some(Duration::from_secs(5)))?;
    client.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut opcode = [0];
    client.read_exact(&mut opcode)?;
    use Ordering::{Acquire, Release};
    match opcode[0] {
        STOP => {
            stopping.store(true, Release);
            Ok(reply(&mut client, Ok(()))?)
        }
        STATUS | TRACE | TRACE_EXCLUSIVE_FILES if stopping.load(Acquire) => Ok(reply(
            &mut client,
            Err(TraceError::backend("tracing daemon is stopping")),
        )?),
        STATUS => Ok(reply(&mut client, Ok(()))?),
        TRACE | TRACE_EXCLUSIVE_FILES => {
            let pid = credentials.pid as u32;
            if fs::metadata(format!("/proc/{pid}/ns/pid"))?.ino()
                != fs::metadata("/proc/self/ns/pid")?.ino()
            {
                return Ok(reply(
                    &mut client,
                    Err(TraceError::backend("client is in another PID namespace")),
                )?);
            }
            let lifetime = match peer_pidfd(&client) {
                Ok(fd) => fd,
                Err(error) => {
                    return Ok(reply(
                        &mut client,
                        Err(TraceError::backend(format!(
                            "could not open the tracing client's pidfd: {error}"
                        ))),
                    )?)
                }
            };
            trace(
                client,
                pid,
                Arc::new(lifetime),
                opcode[0] == TRACE_EXCLUSIVE_FILES,
            )
        }
        _ => Ok(reply(
            &mut client,
            Err(TraceError::backend("unknown tracing daemon request")),
        )?),
    }
}

struct SocketFile(PathBuf);

impl Drop for SocketFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Run the broker in the foreground for one unprivileged Linux UID.
pub fn serve(uid: u32, gid: u32, idle_timeout: Duration) -> Result<(), TraceError> {
    if effective_uid() != 0 || uid == 0 || gid == 0 {
        return Err(TraceError::backend(
            "start the tracing daemon as root for a non-root UID and GID",
        ));
    }
    match DirBuilder::new().mode(0o711).create(DIRECTORY) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let directory = fs::symlink_metadata(DIRECTORY)?;
    if !directory.is_dir() || directory.uid() != 0 || directory.mode() & 0o022 != 0 {
        return Err(TraceError::backend(
            "unexpected owner or mode of tracing daemon runtime directory",
        ));
    }

    // The launcher's umask must not prevent clients from traversing to their sockets.
    fs::set_permissions(DIRECTORY, fs::Permissions::from_mode(0o711))?;

    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(Path::new(DIRECTORY).join(format!("{uid}.lock")))?;
    // SAFETY: flock uses the valid descriptor for the lifetime of the service.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(TraceError::backend(format!(
            "could not lock tracing daemon: {}",
            io::Error::last_os_error()
        )));
    }

    // Verify the installed backend before publishing the service socket.
    let (sender, _events) = bounded(16);
    let mut probe = DynDepTracker::build(std::process::id(), sender);
    probe.start_local()?;
    probe.try_stop()?;

    let path = socket_path(uid);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let listener = UnixListener::bind(&path)?;
    let socket = SocketFile(path);
    fs::set_permissions(&socket.0, fs::Permissions::from_mode(0o660))?;
    std::os::unix::fs::chown(&socket.0, Some(0), Some(gid))?;
    listener.set_nonblocking(true)?;

    let stopping = Arc::new(AtomicBool::new(false));
    let mut workers: Vec<JoinHandle<()>> = Vec::new();
    let mut idle_since = Instant::now();
    while !stopping.load(Ordering::Acquire) {
        workers.retain(|worker| !worker.is_finished());
        if !workers.is_empty() {
            idle_since = Instant::now();
        } else if !idle_timeout.is_zero() && idle_since.elapsed() >= idle_timeout {
            break;
        }
        if workers.len() < MAX_SESSIONS {
            match listener.accept() {
                Ok((client, _)) => {
                    let stopping = Arc::clone(&stopping);
                    workers.push(
                        thread::Builder::new()
                            .name("tupetw-daemon-client".into())
                            .spawn(move || {
                                if let Err(error) = serve_client(client, uid, &stopping) {
                                    log::warn!("Tuporc trace client: {error}");
                                }
                            })?,
                    );
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
    drop(listener);
    drop(socket);
    for worker in workers {
        if worker.join().is_err() {
            log::error!("Tuporc tracing daemon worker panicked");
        }
    }
    Ok(())
}

/// Query or gracefully stop the broker for the current UID.
pub fn control(stop: bool) -> Result<bool, TraceError> {
    let Some(mut stream) = connect()? else {
        return Ok(false);
    };
    stream.write_all(&[if stop { STOP } else { STATUS }])?;
    expect_ok(&mut stream)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    #[test]
    fn preserves_event_paths_and_generations_across_the_socket() {
        let path = PathBuf::from(OsString::from_vec(b"/tmp/tup-\xff".to_vec()));
        let event = EventHeader::new(
            (42 << 32) | 7,
            (40 << 32) | 5,
            crate::EventType::Write,
            String::new(),
            3,
        )
        .with_native_path(path.clone());
        let mut wire = Vec::new();
        write_event(&mut wire, &event, &mut Vec::new(), true).unwrap();
        let (kind, record) = read_frame(&mut wire.as_slice()).unwrap();
        assert_eq!(kind, EVENT);
        let received = decode(&record).unwrap();
        assert_eq!(received.get_process_id(), 42);
        assert_eq!(received.get_process_gen(), 7);
        assert_eq!(received.get_parent_process_id(), 40);
        assert_eq!(received.get_parent_process_gen(), 5);
        assert_eq!(received.get_child_cnt(), 3);
        assert_eq!(received.get_path(), path);
    }

    #[test]
    fn loss_breakdown_survives_the_daemon_error_frame() {
        use crate::linux::{check_losses, LossSample, REASONS};

        let mut cpus = [[LossSample::default(); REASONS.len()]; 2];
        cpus[0][0].count = 3;
        cpus[1][0] = LossSample {
            count: 9,
            result: -i64::from(libc::EAGAIN),
            pid: 123,
            owner_pid: 42,
            ..Default::default()
        };
        cpus[1][0].comm[..3].copy_from_slice(b"ld\n");
        cpus[0][6].count = 2;
        let mut wire = Vec::new();
        reply(
            &mut wire,
            check_losses(&cpus, 500, Duration::from_millis(750)),
        )
        .unwrap();
        let message = expect_ok(&mut wire.as_slice()).unwrap_err().to_string();
        for field in [
            "trace lost 14",
            "drained=500",
            "elapsed=0.750s",
            "ring_file=12",
            "pid=123",
            "owner_pid=42",
            r#"current_comm="ld\n""#,
            "os error 11",
            "task_insert=2",
            "Likely ring buffer pressure",
            "TUPORC_TRACE_STATS=1",
        ] {
            assert!(message.contains(field), "missing {field} in {message}");
        }
        assert!(!message.contains("path_resolution"));
        assert!(!message.contains('\n'));
    }

    #[test]
    fn reports_trace_backend_errors_and_rejects_oversize_messages() {
        let mut wire = Vec::new();
        reply(&mut wire, Err(TraceError::backend("test failure"))).unwrap();
        assert!(expect_ok(&mut wire.as_slice())
            .unwrap_err()
            .to_string()
            .contains("test failure"));
        wire = vec![EVENT];
        wire.extend(((MAX_FRAME + 1) as u32).to_ne_bytes());
        assert!(read_frame(&mut wire.as_slice())
            .unwrap_err()
            .to_string()
            .contains("oversized"));
    }
}
