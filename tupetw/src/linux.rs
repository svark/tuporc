use crate::{EventHeader, EventType, TraceError};
use aya::maps::{Array, MapData, PerCpuArray, RingBuf};
use aya::programs::{BtfTracePoint, FEntry, FExit};
use aya::{Btf, Ebpf};
use crossbeam_channel::{Receiver, Sender};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::thread::JoinHandle;
use std::time::Duration;

pub mod daemon;

/// Linux eBPF implementation of process tree and file access tracing.
///
/// Requires kernel BTF, BPF trampolines, CONFIG_SECURITY, and privileges to load
/// tracing programs. Trace sessions observe children created after startup.
pub struct DynDepTracker {
    root_process_id: u32,
    tracer: Option<Sender<EventHeader>>,
    session: Option<Session>,
}

enum Session {
    Local(LocalSession),
    Remote(daemon::RemoteSession),
}

struct LocalSession {
    // Dropping the object detaches all programs before the reader is drained.
    bpf: Ebpf,
    stop: Sender<()>,
    thread: JoinHandle<Result<(), TraceError>>,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct Configuration {
    root: u32,
    namespace_inum: u32,
}

// SAFETY: repr(C), two u32 fields, no padding or invalid bit patterns.
unsafe impl aya::Pod for Configuration {}

impl DynDepTracker {
    /// Construct a session for newly created descendants of `root_process_id`.
    pub fn build(root_process_id: u32, tracer: Sender<EventHeader>) -> Self {
        Self {
            root_process_id,
            tracer: Some(tracer),
            session: None,
        }
    }

    /// Load and attach the embedded CO-RE programs before any children spawn.
    pub fn start_and_process(&mut self) -> Result<(), TraceError> {
        self.start(false)
    }

    /// Require the tracing daemon for unprivileged build processes.
    pub fn start_build_trace(&mut self) -> Result<(), TraceError> {
        self.start(true)
    }

    fn start(&mut self, require_daemon: bool) -> Result<(), TraceError> {
        if self.session.is_some() || self.tracer.is_none() {
            return Err(TraceError::AlreadyRunning);
        }
        if self.root_process_id == std::process::id() {
            if let Some(stream) = daemon::connect()? {
                let tracer = self.tracer.as_ref().ok_or(TraceError::AlreadyRunning)?.clone();
                let remote = daemon::RemoteSession::start(stream, tracer)?;
                self.tracer.take();
                self.session = Some(Session::Remote(remote));
                return Ok(());
            }
        }
        if require_daemon && daemon::effective_uid() != 0 {
            return Err(TraceError::backend(
                "Linux tracing daemon is not running. Start it with './build_tup.sh trace-daemon start' or ask an administrator to start it for your user.",
            ));
        }
        self.start_local()
    }

    fn start_local(&mut self) -> Result<(), TraceError> {
        let mut bpf = Ebpf::load(aya::include_bytes_aligned!(concat!(
            env!("OUT_DIR"),
            "/trace.bpf.o"
        )))
        .map_err(TraceError::backend)?;
        let btf = Btf::from_sys_fs().map_err(TraceError::backend)?;
        let mut config = Array::<_, Configuration>::try_from(
            bpf.map_mut("config")
                .ok_or_else(|| TraceError::backend("missing config map"))?,
        )
        .map_err(TraceError::backend)?;
        let settings = Configuration {
            root: self.root_process_id,
            namespace_inum: std::fs::metadata("/proc/self/ns/pid")
                .map_err(TraceError::backend)?
                .ino() as u32,
        };
        config.set(0, settings, 0).map_err(TraceError::backend)?;
        for (name, hook) in [
            ("process_fork", "sched_process_fork"),
            ("process_exit", "sched_process_exit"),
            ("process_exec", "sched_process_exec"),
        ] {
            let program: &mut BtfTracePoint = bpf
                .program_mut(name)
                .ok_or_else(|| TraceError::backend(format!("missing program {name}")))?
                .try_into()
                .map_err(TraceError::backend)?;
            program.load(hook, &btf).map_err(TraceError::backend)?;
            program.attach().map_err(TraceError::backend)?;
        }
        for (name, hook) in [
            ("file_open", "security_file_open"),
            ("file_permission", "security_file_permission"),
            ("exclusive_unlink", "vfs_unlink"),
        ] {
            let program: &mut FExit = bpf
                .program_mut(name)
                .ok_or_else(|| TraceError::backend(format!("missing program {name}")))?
                .try_into()
                .map_err(TraceError::backend)?;
            program.load(hook, &btf).map_err(TraceError::backend)?;
            program.attach().map_err(TraceError::backend)?;
        }
        for (name, hook) in [("exclusive_rename", "vfs_rename"), ("exclusive_link", "vfs_link")] {
            let program: &mut FEntry = bpf
                .program_mut(name)
                .ok_or_else(|| TraceError::backend(format!("missing program {name}")))?
                .try_into()
                .map_err(TraceError::backend)?;
            program.load(hook, &btf).map_err(TraceError::backend)?;
            program.attach().map_err(TraceError::backend)?;
        }
        let ring = RingBuf::try_from(
            bpf.take_map("events")
                .ok_or_else(|| TraceError::backend("missing events map"))?,
        )
        .map_err(TraceError::backend)?;
        let lost = PerCpuArray::<_, u64>::try_from(
            bpf.take_map("lost")
                .ok_or_else(|| TraceError::backend("missing lost map"))?,
        )
        .map_err(TraceError::backend)?;
        let (stop, stopped) = crossbeam_channel::bounded(1);
        let tracer = self.tracer.take().ok_or(TraceError::AlreadyRunning)?;
        let thread = std::thread::Builder::new()
            .name("tupetw-bpf".into())
            .spawn(move || consume(ring, lost, tracer, stopped))
            .map_err(TraceError::backend)?;
        self.session = Some(Session::Local(LocalSession { bpf, stop, thread }));
        Ok(())
    }

    /// Detach probes, drain committed records, and report incomplete traces.
    pub fn try_stop(&mut self) -> Result<(), TraceError> {
        match self.session.take() {
            Some(Session::Remote(session)) => session.stop(),
            Some(Session::Local(LocalSession { bpf, stop, thread })) => {
                drop(bpf);
                let _ = stop.send(());
                thread
                    .join()
                    .map_err(|_| TraceError::backend("BPF reader thread panicked"))?
            }
            None => Ok(()),
        }
    }

    /// Stop tracing, logging any failure. Use `try_stop` to handle errors.
    pub fn stop(&mut self) {
        if let Err(e) = self.try_stop() {
            log::error!("Unable to stop BPF trace: {}", e);
        }
    }
}

impl Drop for DynDepTracker {
    fn drop(&mut self) {
        self.stop();
    }
}

fn consume(
    mut ring: RingBuf<MapData>,
    lost: PerCpuArray<MapData, u64>,
    tracer: Sender<EventHeader>,
    stopped: Receiver<()>,
) -> Result<(), TraceError> {
    loop {
        // Bound each batch so a busy producer cannot starve shutdown.
        for _ in 0..8192 {
            let Some(record) = ring.next() else { break };
            tracer.send(decode(&record)?).map_err(TraceError::backend)?;
        }
        match stopped.recv_timeout(Duration::from_millis(10)) {
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            _ => break,
        }
    }
    // Producers have already been detached by try_stop.
    while let Some(record) = ring.next() {
        tracer.send(decode(&record)?).map_err(TraceError::backend)?;
    }
    let losses: u64 = lost
        .get(&0, 0)
        .map_err(TraceError::backend)?
        .iter()
        .copied()
        .sum();
    if losses != 0 {
        return Err(TraceError::EventsLost(losses));
    }
    Ok(())
}

fn decode(bytes: &[u8]) -> Result<EventHeader, TraceError> {
    const HEADER_SIZE: usize = 32;
    if bytes.len() < HEADER_SIZE {
        return Err(TraceError::backend("truncated BPF event header"));
    }
    let process = u64::from_ne_bytes(bytes[0..8].try_into().unwrap());
    let owner = u64::from_ne_bytes(bytes[8..16].try_into().unwrap());
    let kind = u32::from_ne_bytes(bytes[16..20].try_into().unwrap());
    let remaining = u32::from_ne_bytes(bytes[20..24].try_into().unwrap());
    let length = u32::from_ne_bytes(bytes[24..28].try_into().unwrap()) as usize;
    let event_type = match kind {
        0 => EventType::Open,
        1 => EventType::Read,
        2 => EventType::Write,
        3 => EventType::ProcessCreation,
        4 => EventType::ProcessDeletion,
        9 => EventType::ExclusiveCreate,
        10 => EventType::ExclusiveUnlink,
        _ => return Err(TraceError::backend("unknown BPF event kind")),
    };
    if length > 4096 || bytes.len() != HEADER_SIZE + length {
        return Err(TraceError::backend("invalid BPF event path length"));
    }
    let path = if length == 0 {
        std::path::PathBuf::new()
    } else {
        let path = &bytes[HEADER_SIZE..];
        if path.last() != Some(&0) {
            return Err(TraceError::backend("unterminated BPF event path"));
        }
        std::ffi::OsString::from_vec(path[..path.len() - 1].to_vec()).into()
    };
    Ok(EventHeader::new(
        process as i64,
        owner as i64,
        event_type,
        path.to_string_lossy().into_owned(),
        remaining,
    )
    .with_native_path(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStrExt;

    fn record(kind: u32, path: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&((42u64 << 32) | 7).to_ne_bytes());
        bytes.extend_from_slice(&((40u64 << 32) | 5).to_ne_bytes());
        bytes.extend_from_slice(&kind.to_ne_bytes());
        bytes.extend_from_slice(&3u32.to_ne_bytes());
        bytes.extend_from_slice(&(path.len() as u32).to_ne_bytes());
        bytes.extend_from_slice(&0u32.to_ne_bytes());
        bytes.extend_from_slice(path);
        bytes
    }

    #[test]
    fn decodes_kernel_wire_format_and_preserves_unix_filename_bytes() {
        let event = decode(&record(2, b"/tmp/non-utf8-\xff\0")).unwrap();
        assert_eq!(event.get_process_id(), 42);
        assert_eq!(event.get_process_gen(), 7);
        assert_eq!(event.get_parent_process_id(), 40);
        assert_eq!(event.get_parent_process_gen(), 5);
        assert_eq!(event.get_event_type(), EventType::Write);
        assert_eq!(
            event.get_path().as_os_str().as_bytes(),
            b"/tmp/non-utf8-\xff"
        );
    }

    #[test]
    fn decodes_process_exit_with_remaining_descendants() {
        let event = decode(&record(4, b"")).unwrap();
        assert_eq!(event.get_event_type(), EventType::ProcessDeletion);
        assert_eq!(event.get_child_cnt(), 3);
    }

    #[test]
    fn rejects_corrupt_kernel_records() {
        assert!(decode(&[0; 31]).is_err());
        assert!(decode(&record(99, b"")).is_err());
        assert!(decode(&record(1, b"unterminated")).is_err());
        let mut truncated = record(1, b"/file\0");
        truncated.pop();
        assert!(decode(&truncated).is_err());
        assert!(decode(&record(1, &[0; 4097])).is_err());
    }
}
