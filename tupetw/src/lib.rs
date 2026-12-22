//! Process tree and file access tracing using ETW on Windows and eBPF on Linux.
//!
//! Start tracing before spawning children. `EventHeader::get_parent_process_id`
//! identifies the first child of the tracing root that owns a process tree,
//! including for file events; it is not necessarily the immediate parent PID.

use thiserror::Error;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::DynDepTracker;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::DynDepTracker;
#[cfg(target_os = "linux")]
pub use linux::daemon;
#[cfg(not(any(windows, target_os = "linux")))]
mod unsupported;
#[cfg(not(any(windows, target_os = "linux")))]
pub use unsupported::DynDepTracker;

mod files;
pub use files::{FileAccessTracker, FileAccesses};

/// Failure to start, consume, or stop a tracing session.
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum TraceError {
    /// Error returned by the Windows ETW backend.
    #[cfg(windows)]
    #[error("ETW tracing failed: {0:?}")]
    KernelTraceError(ferrisetw::trace::TraceError),
    /// A backend or event reader failure.
    #[error("trace backend failed: {0}")]
    Backend(String),
    /// The caller attempted to restart a session that has already been started.
    #[error("trace session has already been started")]
    AlreadyRunning,
    /// Events were lost; the access set cannot be considered complete.
    #[error("trace lost {0} events or process/path records")]
    EventsLost(u64),
    /// Linux loss counters with per-cause samples from the eBPF probes.
    #[cfg(target_os = "linux")]
    #[error("trace lost {count} events or process/path records. {details}")]
    LinuxEventsLost { count: u64, details: String },
    /// Tracing is not supported on this platform.
    #[error("process file tracing is only supported on Windows and Linux")]
    UnsupportedPlatform,
    /// An error resolving the root used to filter file accesses.
    #[error("unable to resolve trace root: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(windows)]
impl From<ferrisetw::trace::TraceError> for TraceError {
    fn from(error: ferrisetw::trace::TraceError) -> Self {
        Self::KernelTraceError(error)
    }
}

#[cfg(target_os = "linux")]
impl TraceError {
    fn backend(error: impl std::fmt::Display) -> Self {
        Self::Backend(error.to_string())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EventType {
    Open = 0,
    Read = 1,
    Write = 2,
    ProcessCreation = 3,
    ProcessDeletion = 4,
    Delete = 5,
    MapFile = 6,
    CreateOrOverwrite = 7,
    /// A query for directory entries, distinct from opening a file or probing metadata.
    DirectoryEnumeration = 8,
    /// Creation of a new file with O_CREAT and O_EXCL.
    ExclusiveCreate = 9,
    /// Successful unlink of the same exclusively created entry by its rule.
    ExclusiveUnlink = 10,
}

#[derive(Clone, Debug)]
pub struct EventHeader {
    process_id: i64,
    parent_process_id: i64,
    event_type: EventType,
    file_path: String,
    child_count: u32,
    native_path: Option<std::path::PathBuf>,
}

impl EventHeader {
    pub fn new(
        process_id: i64,
        parent_process_id: i64,
        event_type: EventType,
        file_path: String,
        child_count: u32,
    ) -> Self {
        Self {
            process_id,
            parent_process_id,
            event_type,
            file_path,
            child_count,
            native_path: None,
        }
    }
    pub fn get_process_id(&self) -> u32 {
        (self.process_id >> 0x20) as u32
    }
    pub fn get_process_gen(&self) -> u32 {
        ((self.process_id << 0x20) >> 0x20) as u32
    }
    pub fn get_parent_process_id(&self) -> u32 {
        (self.parent_process_id >> 0x20) as _
    }
    /// Generation of the first child owning this event's process tree.
    pub fn get_parent_process_gen(&self) -> u32 {
        self.parent_process_id as u32
    }
    pub fn get_event_type(&self) -> EventType {
        let evt = self.event_type.clone();
        evt
    }
    pub fn get_file_path(&self) -> &String {
        &self.file_path
    }
    /// File path without lossy conversion of Unix filename bytes.
    pub fn get_path(&self) -> &std::path::Path {
        self.native_path
            .as_deref()
            .unwrap_or_else(|| std::path::Path::new(&self.file_path))
    }
    #[cfg(target_os = "linux")]
    fn with_native_path(mut self, path: std::path::PathBuf) -> Self {
        self.native_path = Some(path);
        self
    }
    pub fn get_child_cnt(&self) -> u32 {
        self.child_count
    }
}

pub trait TraceContext {
    fn get_root_process_id(&self) -> u32;
    fn start(&mut self);
    fn stop(&mut self);
    fn enable(&mut self);
    fn disable(&mut self);
    fn event_trace(&mut self, event_header: &EventHeader);
}
