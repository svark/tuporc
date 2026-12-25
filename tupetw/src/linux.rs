use crate::{EventHeader, EventType, TraceError};
use aya::maps::{Array, MapData, PerCpuArray, RingBuf};
use aya::programs::{BtfTracePoint, FEntry, FExit};
use aya::{Btf, Ebpf};
use crossbeam_channel::{Receiver, Sender};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::thread::JoinHandle;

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
                let tracer = self
                    .tracer
                    .as_ref()
                    .ok_or(TraceError::AlreadyRunning)?
                    .clone();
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
        for (name, hook) in [
            ("exclusive_rename", "vfs_rename"),
            ("exclusive_link", "vfs_link"),
        ] {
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
        let lost = PerCpuArray::<_, Losses>::try_from(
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

// Matches enum loss_reason and struct loss_sample in bpf/trace.bpf.c.
const REASONS: [(&str, &str); 9] = [
    ("ring_file", "File events could not enter the ring"),
    ("ring_process", "Process events could not enter the ring"),
    (
        "path_resolution",
        "Check bpf_d_path and the 4096-byte path limit",
    ),
    (
        "scratch_lookup",
        "Per-CPU path scratch storage was unavailable",
    ),
    (
        "owner_insert",
        "Check process-tree map capacity and memory pressure",
    ),
    (
        "owner_missing",
        "Fork found no counter for the tracked process tree",
    ),
    (
        "task_insert",
        "Check task map capacity and memory pressure at fork",
    ),
    ("exec_pid", "Check PID namespace translation at exec"),
    (
        "exec_update",
        "Check task map capacity and memory pressure at exec",
    ),
];

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct LossSample {
    count: u64,
    result: i64,
    pid: u32,
    owner_pid: u32,
    comm: [u8; 16],
}

// SAFETY: repr(C) integers with no padding or invalid bit patterns.
unsafe impl aya::Pod for LossSample {}
type Losses = [LossSample; REASONS.len()];

fn check_losses(
    cpus: &[Losses],
    drained: u64,
    elapsed: std::time::Duration,
) -> Result<(), TraceError> {
    let mut count = 0;
    let mut causes = Vec::new();
    let mut ring_pressure = false;
    for (index, (name, hint)) in REASONS.iter().enumerate() {
        let total: u64 = cpus.iter().map(|cpu| cpu[index].count).sum();
        if total == 0 {
            continue;
        }
        count += total;
        // A representative sample, not necessarily the first failure across CPUs.
        let sample = cpus
            .iter()
            .map(|cpu| cpu[index])
            .max_by_key(|s| s.count)
            .unwrap();
        let result = match sample.result {
            -4095..=-1 => format!(
                ", {}",
                std::io::Error::from_raw_os_error(-sample.result as i32)
            ),
            0 => String::new(),
            rc => format!(", result={rc}"),
        };
        if name.starts_with("ring_") && sample.result == -i64::from(libc::EAGAIN) {
            ring_pressure = true;
        }
        // The current task can be the parent at fork. Escape untrusted task names.
        let end = sample
            .comm
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(sample.comm.len());
        let comm = String::from_utf8_lossy(&sample.comm[..end]);
        causes.push(format!(
            "{name}={total} (sample pid={}, owner_pid={}, current_comm={comm:?}{result}). {hint}.",
            sample.pid, sample.owner_pid
        ));
    }
    if count == 0 {
        return Ok(());
    }
    if ring_pressure {
        causes.push("Likely ring buffer pressure from an I/O burst or slow consumer. Retry with fewer jobs (-j) and TUPORC_TRACE_STATS=1.".into());
    }
    Err(TraceError::LinuxEventsLost {
        count,
        details: format!(
            "Linux eBPF drained={drained} elapsed={:.3}s. {}",
            elapsed.as_secs_f64(),
            causes.join(" ")
        ),
    })
}

fn consume(
    mut ring: RingBuf<MapData>,
    lost: PerCpuArray<MapData, Losses>,
    tracer: Sender<EventHeader>,
    stopped: Receiver<()>,
) -> Result<(), TraceError> {
    let started = std::time::Instant::now();
    let mut drained = 0;
    let mut fds = [daemon::pollfd(&ring)];
    loop {
        // Drain bursts without pausing between batches. try_stop detaches the
        // producers before signalling, so shutdown always has a finite tail.
        while let Some(record) = ring.next() {
            tracer.send(decode(&record)?).map_err(TraceError::backend)?;
            drained += 1;
        }
        if !matches!(
            stopped.try_recv(),
            Err(crossbeam_channel::TryRecvError::Empty)
        ) {
            break;
        }
        // Wake on new events. The timeout only bounds idle shutdown latency.
        daemon::poll_readable(&mut fds, 10)?;
        if fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return Err(TraceError::backend("BPF event ring unavailable"));
        }
    }
    // Producers have already been detached by try_stop.
    while let Some(record) = ring.next() {
        tracer.send(decode(&record)?).map_err(TraceError::backend)?;
        drained += 1;
    }
    let losses = lost.get(&0, 0).map_err(|e| {
        TraceError::backend(format!(
            "could not read BPF loss counters after {drained} events: {e}"
        ))
    })?;
    check_losses(&losses, drained, started.elapsed())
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
    fn empty_loss_counters_are_successful() {
        let cpu = [LossSample::default(); REASONS.len()];
        assert!(check_losses(&[cpu], 123, std::time::Duration::ZERO).is_ok());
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
