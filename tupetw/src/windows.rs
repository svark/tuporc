use crate::{EventHeader, EventType, TraceError};
use ferrisetw::parser::Parser;
use ferrisetw::provider::kernel_providers::{
    KernelProvider, DISK_FILE_IO_PROVIDER, DISK_IO_PROVIDER, FILE_INIT_IO_PROVIDER,
    FILE_IO_PROVIDER, PROCESS_PROVIDER, VAMAP_PROVIDER,
};
use ferrisetw::provider::Provider;
use ferrisetw::trace;
use ferrisetw::trace::*;
use log::debug;
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf, Prefix};
use windows::core::PCWSTR;
use windows::Win32::Storage::FileSystem::{QueryDosDeviceW, FILE_ATTRIBUTE_DIRECTORY};
use windows::Win32::System::Diagnostics::Etw::{
    ControlTraceW, EVENT_TRACE_CONTROL_STOP, EVENT_TRACE_PROPERTIES,
};

// Obtain the final loss counters from the same call that flushes the last buffers.
fn stop_and_check(name: &std::ffi::OsStr) -> Result<(), TraceError> {
    #[repr(C)]
    struct Statistics {
        props: EVENT_TRACE_PROPERTIES,
        logger: [u16; 1025],
        logfile: [u16; 1025],
    }
    let mut stats = Statistics {
        props: Default::default(),
        logger: [0; 1025],
        logfile: [0; 1025],
    };
    stats.props.Wnode.BufferSize = std::mem::size_of::<Statistics>() as u32;
    stats.props.LoggerNameOffset = std::mem::offset_of!(Statistics, logger) as u32;
    stats.props.LogFileNameOffset = std::mem::offset_of!(Statistics, logfile) as u32;
    let name = windows::core::HSTRING::from(name);
    // SAFETY: the two output strings are inside the advertised properties buffer.
    let status = unsafe {
        ControlTraceW(
            Default::default(),
            &name,
            &mut stats.props,
            EVENT_TRACE_CONTROL_STOP,
        )
    };
    status
        .ok()
        .map_err(|e| TraceError::Backend(format!("Cannot drain ETW: {e}")))?;
    check_trace_loss(&stats.props)
}

fn check_trace_loss(p: &EVENT_TRACE_PROPERTIES) -> Result<(), TraceError> {
    if p.EventsLost != 0 || p.RealTimeBuffersLost != 0 || p.LogBuffersLost != 0 {
        return Err(TraceError::Backend(format!(
            "Incomplete ETW trace: {} events, {} real-time buffers and {} log buffers lost \
             ({} of {} buffers free, min {}, max {}, {} KiB per buffer)",
            p.EventsLost,
            p.RealTimeBuffersLost,
            p.LogBuffersLost,
            p.FreeBuffers,
            p.NumberOfBuffers,
            p.MinimumBuffers,
            p.MaximumBuffers,
            p.BufferSize
        )));
    }
    Ok(())
}

fn open_succeeded(status: u32) -> bool {
    status as i32 >= 0
}

fn is_directory_open(options: u32, attributes: u32) -> bool {
    const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
    options & FILE_DIRECTORY_FILE != 0 || attributes & FILE_ATTRIBUTE_DIRECTORY.0 != 0
}

fn create_changed_file(status: u32, information: u64) -> bool {
    // IoStatus.Information: FILE_SUPERSEDED, FILE_CREATED, FILE_OVERWRITTEN.
    open_succeeded(status) && matches!(information, 0 | 2 | 3)
}

#[derive(Default)]
struct FileIoPaths {
    drives: Vec<(String, String)>,
    names: HashMap<u64, PathBuf>,
    opened: HashMap<u64, PathBuf>,
    open_paths: HashMap<String, PathBuf>,
}

impl FileIoPaths {
    fn new() -> Self {
        let mut drives = Vec::new();
        let mut target = [0u16; 32768];
        for letter in b'A'..=b'Z' {
            let name = [u16::from(letter), u16::from(b':'), 0];
            // Translate NT volume names without opening any observed file.
            let len = unsafe { QueryDosDeviceW(PCWSTR(name.as_ptr()), Some(&mut target)) };
            if len != 0 {
                let end = target[..len as usize]
                    .iter()
                    .position(|&ch| ch == 0)
                    .unwrap_or(len as usize);
                let device = String::from_utf16_lossy(&target[..end]);
                drives.push((device, format!("{}:", char::from(letter))));
            }
        }
        Self {
            drives,
            ..Self::default()
        }
    }

    fn remember_open(&mut self, file_object: u64, name: String) -> Option<PathBuf> {
        let path = match self.open_paths.get(&name) {
            Some(path) => path.clone(),
            None => {
                let Some(path) = workspace_comparable_path(&name, &self.drives) else {
                    self.opened.remove(&file_object);
                    return None;
                };
                self.open_paths.insert(name, path.clone());
                path
            }
        };
        self.opened.insert(file_object, path.clone());
        Some(path)
    }

    fn resolve(&mut self, file_object: u64, file_key: Option<u64>) -> Option<&Path> {
        if let Some(path) = file_key.and_then(|key| self.names.get_mut(&key)) {
            if let Some(resolved) = workspace_comparable_path(&path.to_string_lossy(), &self.drives)
            {
                *path = resolved;
                return Some(path);
            }
        }
        self.opened.get(&file_object).map(PathBuf::as_path)
    }
}

fn strip_path_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let (head, tail) = path.split_at_checked(prefix.len())?;
    head.eq_ignore_ascii_case(prefix).then_some(tail)
}

fn workspace_comparable_path(name: &str, drives: &[(String, String)]) -> Option<PathBuf> {
    let name = name.replace('/', "\\");
    let path = if let Some(tail) = strip_path_prefix(&name, r"\Device\Mup\")
        .or_else(|| strip_path_prefix(&name, r"\\?\UNC\"))
        .or_else(|| strip_path_prefix(&name, r"\??\UNC\"))
    {
        format!(r"\\{tail}")
    } else if strip_path_prefix(&name, r"\Device\").is_some() {
        let (drive, tail) = drives.iter().find_map(|(device, drive)| {
            let tail = strip_path_prefix(&name, device)?;
            tail.starts_with('\\').then_some((drive, tail))
        })?;
        format!("{drive}{tail}")
    } else {
        name.strip_prefix(r"\\?\")
            .or_else(|| name.strip_prefix(r"\??\"))
            .unwrap_or(&name)
            .to_owned()
    };
    let path = Path::new(&path);
    let mut components = path.components();
    let Component::Prefix(prefix) = components.next()? else {
        return None;
    };
    if !path.is_absolute() || !matches!(prefix.kind(), Prefix::Disk(_) | Prefix::UNC(_, _)) {
        return None;
    }
    let mut normalized = PathBuf::from(prefix.as_os_str());
    for component in components {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            _ => normalized.push(component),
        }
    }
    Some(normalized)
}

pub struct DynDepTracker {
    //kernel_trace_builder: TraceBuilder<KernelTrace>,
    process_provider: Option<Provider>,
    file_init_io_provider: Option<Provider>,
    kernel_trace: Option<KernelTrace>,
    processing_thread: Option<std::thread::JoinHandle<Result<(), TraceError>>>,
}

impl DynDepTracker {
    pub fn build(
        root_process_id: u32,
        tracer: crossbeam_channel::Sender<EventHeader>,
    ) -> DynDepTracker {
        let kernel_provider_process = &PROCESS_PROVIDER;

        let provider_builder = Provider::kernel(kernel_provider_process);
        let mut active_processtreeids = HashSet::new();
        active_processtreeids.insert(root_process_id);
        let mut processtreeids_disc_io = HashSet::new();
        processtreeids_disc_io.insert(root_process_id);
        let (tx, rx) = crossbeam_channel::unbounded();
        let (txpar, rxpar) = crossbeam_channel::unbounded();

        const PROC_CREATION_OPCODE: u8 = 1;
        const PROC_DELETION_OPCODE: u8 = 2;
        log::info!("Tracing process id: {}", root_process_id);
        let ctx_process = tracer.clone();
        let mut proc_generation = HashMap::new();
        let mut process_images = HashMap::new();
        let mut parents = HashMap::new();
        let mut numchildren_and_self = HashMap::new();
        let provider_process = provider_builder
            .add_callback(move |event, schema_locator| {
                let op = event.opcode();
                let generation = |id| {
                    if let Some(gen) = proc_generation.get(&id) {
                        *gen
                    } else {
                        0
                    }
                };
                let gen_proc = |id| {
                    let cur_gen = generation(id);
                    let cur_id: i64 = (id as i64) << 0x20 | cur_gen as i64;
                    cur_id
                };
                if op == PROC_CREATION_OPCODE {
                    // process creation
                    if let Ok(sch) = schema_locator.event_schema(event) {
                        let parser = Parser::create(event, &sch);
                        if let Ok(parent_id) = parser.try_parse::<u32>("ParentId") {
                            if let Ok(processid) = parser.try_parse::<u32>("ProcessId") {
                                let ppid = gen_proc(parent_id);
                                if parent_id == root_process_id || parents.contains_key(&ppid) {
                                    if active_processtreeids.insert(processid) {
                                        let cur_id: i64 = gen_proc(processid);
                                        numchildren_and_self.insert(
                                            cur_id,
                                            numchildren_and_self.get(&cur_id).unwrap_or(&0) + 1,
                                        );
                                        tx.send((processid, op)).unwrap();
                                        // only keep the parent which is the closest to the root or root itself
                                        let parent_id = if let Some(&p) = parents.get(&ppid) {
                                            p
                                        } else {
                                            log::warn!("Child process id: {}", processid);
                                            cur_id
                                        };
                                        parents.insert(cur_id, parent_id);
                                        numchildren_and_self.insert(
                                            parent_id,
                                            numchildren_and_self.get(&parent_id).unwrap_or(&0) + 1,
                                        );
                                        txpar.send((cur_id, parent_id)).unwrap();
                                        log::debug!(
                                            "Process id: {} created with parent {}",
                                            processid,
                                            parent_id >> 0x20
                                        );
                                        let image = parser
                                            .try_parse::<String>("ImageFileName")
                                            .unwrap_or_default();
                                        if !image.is_empty() {
                                            process_images.insert(cur_id, image.clone());
                                        }
                                        ctx_process
                                            .send(EventHeader::new(
                                                cur_id,
                                                parent_id,
                                                EventType::ProcessCreation,
                                                image,
                                                0,
                                            ))
                                            .unwrap();
                                    }
                                }
                            }
                        }
                    }
                } else if op == PROC_DELETION_OPCODE {
                    // process deletion
                    if let Ok(sch) = schema_locator.event_schema(event) {
                        let parser = Parser::create(event, &sch);
                        if let Ok(processid) = parser.try_parse::<u32>("ProcessId") {
                            if active_processtreeids.remove(&processid) {
                                log::debug!("Process id: {} deleted", processid);
                                let pid = gen_proc(processid);
                                let g = proc_generation.entry(processid).or_insert(0);
                                tx.send((processid, op)).unwrap();
                                *g += 1;
                                if numchildren_and_self.contains_key(&pid) {
                                    numchildren_and_self.entry(pid).and_modify(|x| *x -= 1);
                                }
                                txpar.send((pid, 0)).unwrap();
                                let parent_id = parents.get(&pid).cloned().unwrap_or(0);
                                {
                                    if parent_id > 0 {
                                        numchildren_and_self
                                            .entry(parent_id)
                                            .and_modify(|x| *x -= 1);
                                    }
                                    let child_count = if parent_id != 0 {
                                        numchildren_and_self[&parent_id]
                                    } else {
                                        0u32
                                    };
                                    let start_image = process_images.remove(&pid);
                                    let image = parser
                                        .try_parse::<String>("ImageFileName")
                                        .ok()
                                        .filter(|image| !image.is_empty())
                                        .or(start_image)
                                        .unwrap_or_default();
                                    ctx_process
                                        .send(EventHeader::new(
                                            pid,
                                            parent_id,
                                            EventType::ProcessDeletion,
                                            image,
                                            child_count,
                                        ))
                                        .unwrap();
                                }
                                debug!("Process id: {} deleted & processed", processid);
                                if parent_id != 0 {
                                    debug!("Parent id: {}", parent_id);
                                } else {
                                    debug!("Process id: {} deleted but has no parent", processid);
                                }
                            }
                        }
                    }
                }
            })
            .build();

        // FileIo_Name uses the File I/O GUID and needs both disk I/O flags.
        let file_io_and_init_provider = KernelProvider::new(
            FILE_IO_PROVIDER.guid,
            FILE_IO_PROVIDER.flags
                | FILE_INIT_IO_PROVIDER.flags
                | DISK_IO_PROVIDER.flags
                | DISK_FILE_IO_PROVIDER.flags
                | VAMAP_PROVIDER.flags,
        );
        let provider_builder = Provider::kernel(&file_io_and_init_provider);
        let ctx_io = tracer.clone();
        let mut parent_ids = HashMap::new();
        let mut proc_generations = HashMap::new();
        let mut file_paths = FileIoPaths::new();
        let mut pending_creates = HashMap::new();
        let provider_disc_io = provider_builder
            .add_callback(move |event, schema_locator| {
                while let Ok((id, op)) = rx.try_recv() {
                    if op == PROC_CREATION_OPCODE {
                        processtreeids_disc_io.insert(id);
                        debug!("keeping a vigil for disc file io by process id: {}", id);
                    } else if op == PROC_DELETION_OPCODE {
                        processtreeids_disc_io.remove(&id);
                        debug!("discarding disc file io by process id: {}", id);
                    }
                }
                while let Ok((cur_id, parent_id)) = rxpar.try_recv() {
                    if parent_id != 0 {
                        parent_ids.insert(cur_id, parent_id);
                    }
                    proc_generations.insert((cur_id >> 0x20) as u32, cur_id & 0xffffffff);
                }
                let generation = |id| {
                    if let Some(gen) = proc_generations.get(&id) {
                        *gen
                    } else {
                        0
                    }
                };
                let gen_proc = |id| {
                    let cur_gen = generation(id);
                    let cur_id: i64 = (id as i64) << 0x20 | cur_gen;
                    cur_id
                };

                let opcode = event.opcode();
                const MAP_FILE_OPCODE: u8 = 37;
                const CREATE_OPCODE: u8 = 64;
                // FileIo_DirEnum. A directory change notification (77) isn't a listing.
                const DIR_ENUM_OPCODE: u8 = 72;
                const OPERATION_END_OPCODE: u8 = 76;
                let header_pid = event.process_id();
                let is_tracked =
                    |pid| pid != root_process_id && processtreeids_disc_io.contains(&pid);
                if !matches!(
                    opcode,
                    0 | 32 | 35 | 36 | MAP_FILE_OPCODE | 66 | OPERATION_END_OPCODE
                ) && !(is_tracked(header_pid)
                    && matches!(opcode, 64 | 67..=70 | DIR_ENUM_OPCODE))
                {
                    return;
                }
                let Ok(schema) = schema_locator.event_schema(event) else {
                    return;
                };
                let parser = Parser::create(event, &schema);
                if opcode == OPERATION_END_OPCODE {
                    let Ok(irp) = parser.try_parse::<u64>("IrpPtr") else {
                        return;
                    };
                    let Some((pid, parent_pid, path, may_change_file, directory)) =
                        pending_creates.remove(&irp)
                    else {
                        return;
                    };
                    let Ok(status) = parser.try_parse::<u32>("NtStatus") else {
                        return;
                    };
                    if !open_succeeded(status) {
                        return;
                    }
                    let path: PathBuf = path;
                    let path = path.to_string_lossy().into_owned();
                    if may_change_file
                        && parser.try_parse::<u64>("ExtraInfo").is_ok_and(|info| {
                            if directory {
                                info == 2
                            } else {
                                create_changed_file(status, info)
                            }
                        })
                    {
                        ctx_io
                            .send(EventHeader::new(
                                pid,
                                parent_pid,
                                EventType::CreateOrOverwrite,
                                path.clone(),
                                0,
                            ))
                            .unwrap();
                    }
                    if !directory {
                        ctx_io
                            .send(EventHeader::new(pid, parent_pid, EventType::Open, path, 0))
                            .unwrap();
                    }
                    return;
                }
                let process_id = if opcode == MAP_FILE_OPCODE {
                    // MapFile identifies the mapping process in its payload.
                    match parser.try_parse::<u32>("ProcessId") {
                        Ok(pid) if is_tracked(pid) => pid,
                        _ => return,
                    }
                } else {
                    header_pid
                };
                let file_object = parser.try_parse::<u64>("FileObject").unwrap_or(0);
                if file_object == 0 && matches!(opcode, 0 | 32 | 35 | 36 | 64 | 66) {
                    return;
                }

                // Name events can be emitted outside the rule's process tree.
                match opcode {
                    0 | 32 | 36 => {
                        if let Ok(name) = parser.try_parse::<String>("FileName") {
                            file_paths.names.insert(file_object, PathBuf::from(name));
                        }
                        return;
                    }
                    35 => {
                        file_paths.names.remove(&file_object);
                        return;
                    }
                    66 => {
                        file_paths.opened.remove(&file_object);
                        return;
                    }
                    _ => {}
                }

                let pid = gen_proc(process_id);
                let Some(&parent_process_id) = parent_ids.get(&pid) else {
                    return;
                };
                let (event_type, path) = if opcode == MAP_FILE_OPCODE {
                    // The map event's file object is the key used by file name events.
                    let file_key = if file_object != 0 {
                        file_object
                    } else {
                        match parser.try_parse::<u64>("FileKey") {
                            Ok(key) if key != 0 => key,
                            _ => return,
                        }
                    };
                    let Some(path) = file_paths.resolve(file_key, Some(file_key)) else {
                        return;
                    };
                    (EventType::MapFile, path.to_owned())
                } else if opcode == CREATE_OPCODE {
                    let Ok(path) = parser.try_parse::<String>("OpenPath") else {
                        return;
                    };
                    let Some(path) = file_paths.remember_open(file_object, path) else {
                        return;
                    };
                    let options = parser.try_parse::<u32>("CreateOptions");
                    let attributes = parser
                        .try_parse::<u32>("FileAttributes")
                        .unwrap_or_default();
                    let directory = is_directory_open(
                        options.as_ref().copied().unwrap_or_default(),
                        attributes,
                    );
                    if let Ok(irp) = parser.try_parse::<u64>("IrpPtr") {
                        if irp != 0 {
                            let may_change_file =
                                options.is_ok_and(|options| matches!(options >> 24, 0 | 2..=5));
                            pending_creates.insert(
                                irp,
                                (pid, parent_process_id, path, may_change_file, directory),
                            );
                        }
                    }
                    return;
                } else {
                    let kind = match opcode {
                        DIR_ENUM_OPCODE => EventType::DirectoryEnumeration,
                        67 => EventType::Read,
                        68 => EventType::Write,
                        70 => EventType::Delete,
                        69 if matches!(parser.try_parse::<u32>("InfoClass"), Ok(13 | 64))
                            && parser
                                .try_parse::<u32>("ExtraInfo")
                                .is_ok_and(|flags| flags & 1 != 0) =>
                        {
                            EventType::Delete
                        }
                        _ => return,
                    };
                    let file_key = parser.try_parse::<u64>("FileKey").ok();
                    let Some(path) = file_paths.resolve(file_object, file_key) else {
                        return;
                    };
                    (kind, path.to_owned())
                };
                ctx_io
                    .send(EventHeader::new(
                        pid,
                        parent_process_id,
                        event_type,
                        path.to_string_lossy().into_owned(),
                        0,
                    ))
                    .unwrap();
            })
            .build();
        DynDepTracker {
            process_provider: Some(provider_process),
            file_init_io_provider: Some(provider_disc_io),
            kernel_trace: None,
            processing_thread: None,
        }
    }

    pub fn start_and_process(&mut self) -> Result<(), TraceError> {
        self.start_trace(KernelTrace::new())
    }

    pub fn start_and_process_named(&mut self, session_name: String) -> Result<(), TraceError> {
        self.start_trace(KernelTrace::new().named(session_name))
    }

    fn start_trace(&mut self, builder: trace::TraceBuilder<KernelTrace>) -> Result<(), TraceError> {
        if self.process_provider.is_none() || self.file_init_io_provider.is_none() {
            return Err(TraceError::AlreadyRunning);
        }
        // ferrisetw uses a shared ETW pool. With no minimum, it can start
        // with two buffers, before the consumer is running. Reserve 16 MiB
        // for system-wide startup bursts and let the pool grow to 64 MiB.
        let b = builder
            .set_trace_properties(TraceProperties {
                buffer_size: 128,
                min_buffer: 128,
                max_buffer: 512,
                ..TraceProperties::default()
            })
            .enable(self.process_provider.take().unwrap())
            .enable(self.file_init_io_provider.take().unwrap());
        let o = b.start();
        if let Err(e) = o {
            log::error!("Error: {:?}", e);
            return Err(TraceError::from(e));
        }
        let (trace, handle) = o.unwrap();
        self.processing_thread = Some(std::thread::spawn(move || {
            KernelTrace::process_from_handle(handle).map_err(TraceError::from)
        }));
        self.kernel_trace = Some(trace);
        Ok(())
    }
    pub fn try_stop(&mut self) -> Result<(), TraceError> {
        if let Some(kt) = self.kernel_trace.take() {
            // Stop the session before closing the consumer so buffered events are
            // delivered. Keep callback data alive until ProcessTrace has returned.
            if let Err(e) = stop_and_check(&kt.trace_name()) {
                log::error!("Unable to flush trace: {:?}", e);
                let _ = kt.stop();
                if let Some(thread) = self.processing_thread.take() {
                    let _ = thread.join();
                }
                return Err(e);
            }
            if let Some(thread) = self.processing_thread.take() {
                thread
                    .join()
                    .map_err(|_| TraceError::Backend("ETW reader thread panicked".into()))??;
            }
            drop(kt);
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Err(e) = self.try_stop() {
            log::error!("Unable to stop ETW trace: {}", e);
        }
    }
}

impl Drop for DynDepTracker {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_any_kernel_event_or_buffer_loss() {
        let properties = EVENT_TRACE_PROPERTIES::default();
        assert!(check_trace_loss(&properties).is_ok());
        for (events, real_time, log) in [(1, 0, 0), (0, 1, 0), (0, 0, 1)] {
            let properties = EVENT_TRACE_PROPERTIES {
                EventsLost: events,
                RealTimeBuffersLost: real_time,
                LogBuffersLost: log,
                ..Default::default()
            };
            let error = check_trace_loss(&properties).unwrap_err().to_string();
            assert!(error.contains(&format!(
                "{events} events, {real_time} real-time buffers and {log} log buffers lost"
            )));
        }
    }

    #[test]
    fn normalizes_etw_paths_without_requiring_files_to_exist() {
        let drives = vec![(r"\Device\HarddiskVolume4".into(), "Q:".into())];
        for name in [
            r"\device\harddiskvolume4\does-not-exist\tmp\..\test.lib",
            r"\??\Q:\does-not-exist\tmp\..\test.lib",
            r"\\?\Q:\does-not-exist\tmp\..\test.lib",
            "Q:/does-not-exist/./test.lib",
        ] {
            assert_eq!(
                workspace_comparable_path(name, &drives),
                Some(PathBuf::from(r"Q:\does-not-exist\test.lib"))
            );
        }
        for name in [
            r"\Device\Mup\server\share\test.lib",
            r"\\?\UNC\server\share\test.lib",
        ] {
            assert_eq!(
                workspace_comparable_path(name, &drives),
                Some(PathBuf::from(r"\\server\share\test.lib"))
            );
        }
        assert_eq!(
            workspace_comparable_path(r"\Device\HarddiskVolume40\test.lib", &drives),
            None
        );
    }

    #[test]
    fn recognizes_failed_opens_and_directory_flags() {
        assert!(open_succeeded(0));
        assert!(!open_succeeded(0xc0000034)); // STATUS_OBJECT_NAME_NOT_FOUND
        assert!(is_directory_open(0x0100_0001, 0));
        assert!(is_directory_open(0, FILE_ATTRIBUTE_DIRECTORY.0));
        assert!(!is_directory_open(0x0100_0040, 0));
        assert!(!is_directory_open(0, 0));
    }

    #[test]
    fn only_successful_creates_and_overwrites_change_the_file() {
        for disposition in [0, 2, 3] {
            assert!(create_changed_file(0, disposition));
            assert!(!create_changed_file(0xc0000022, disposition));
        }
        for disposition in [1, 4, 5] {
            assert!(!create_changed_file(0, disposition));
        }
    }

    #[test]
    fn operations_resolve_file_names_through_file_keys_and_open_objects() {
        let mut paths = FileIoPaths::default();
        paths
            .names
            .insert(27, PathBuf::from(r"C:\build\sample.obj"));
        paths.opened.insert(46, PathBuf::from(r"C:\build\old.obj"));

        assert_eq!(
            paths.resolve(45, Some(27)),
            Some(std::path::Path::new(r"C:\build\sample.obj"))
        );
        assert_eq!(
            paths.resolve(46, Some(27)),
            Some(std::path::Path::new(r"C:\build\sample.obj"))
        );
        assert_eq!(
            paths.resolve(46, Some(28)),
            Some(std::path::Path::new(r"C:\build\old.obj"))
        );
        paths.opened.remove(&46);
        assert_eq!(paths.resolve(46, Some(28)), None);
    }
}
