use crate::{EventHeader, EventType, TraceError};
use dunce::canonicalize;
use ferrisetw::parser::Parser;
use ferrisetw::provider::kernel_providers::{
    KernelProvider, FILE_INIT_IO_PROVIDER, PROCESS_PROVIDER,
};
use ferrisetw::provider::Provider;
use ferrisetw::trace;
use ferrisetw::trace::*;
use log::debug;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
pub struct DynDepTracker {
    //kernel_trace_builder: TraceBuilder<KernelTrace>,
    process_provider: Option<Provider>,
    file_init_io_provider: Option<Provider>,
    kernel_trace: Option<KernelTrace>,
    processing_thread: Option<std::thread::JoinHandle<()>>,
}

impl DynDepTracker {
    pub fn build(
        root_process_id: u32,
        tracer: crossbeam_channel::Sender<EventHeader>,
    ) -> DynDepTracker {
        let kernel_provider_process = &PROCESS_PROVIDER;
        let kernel_provider_file_io = &FILE_INIT_IO_PROVIDER;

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
                                        ctx_process
                                            .send(EventHeader::new(
                                                cur_id,
                                                parent_id,
                                                EventType::ProcessCreation,
                                                "".to_string(),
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
                                    ctx_process
                                        .send(EventHeader::new(
                                            pid,
                                            parent_id,
                                            EventType::ProcessDeletion,
                                            "".to_string(),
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

        // Include both file-name initialization events and file operation
        // events. SetInfo/Delete are emitted under FILE_IO, while FILE_IO_INIT
        // supplies the file-object-to-path names used to resolve them.
        const FILE_IO_AND_INIT_FLAGS: u32 = 0x0200_0000 | 0x0400_0000;
        let file_io_and_init_provider =
            KernelProvider::new(kernel_provider_file_io.guid, FILE_IO_AND_INIT_FLAGS);
        let provider_builder = Provider::kernel(&file_io_and_init_provider);
        let ctx_io = tracer.clone();
        let mut parent_ids = HashMap::new();
        let mut proc_generations = HashMap::new();
        let mut fileobject_to_file_path = HashMap::new();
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

                if event.process_id() == root_process_id || event.process_id() == 0 {
                    return;
                }
                if processtreeids_disc_io.contains(&event.process_id()) {
                    if let Ok(sch) = schema_locator.event_schema(event) {
                        let parser = Parser::create(event, &sch);
                        let opname = sch.opcode_name();
                        if event.opcode() == 64 {
                            if let Ok(open_path) = parser.try_parse::<String>("OpenPath") {
                                let open_path_buf = if open_path
                                    .starts_with("\\Device\\HarddiskVolume")
                                {
                                    PathBuf::from(open_path.replacen("\\Device\\", "\\\\?\\", 1))
                                } else {
                                    PathBuf::from(open_path.as_str())
                                };
                                let open_path =
                                    canonicalize(open_path_buf).unwrap_or(PathBuf::from(open_path));
                                // print!("Open path: {:?}: ", &open_path);
                                if open_path.is_file() {
                                    //print!("CreateOptions:{}", parser.try_parse::<u32>("CreateOptions").unwrap());
                                    let fo = parser.try_parse::<u64>("FileObject").unwrap_or(0);
                                    let pid = gen_proc(event.process_id());
                                    let parent_process_id = *parent_ids.get(&pid).unwrap_or(&0);
                                    //log::debug!("Opcode: {} code:{} for open_path:{} parentid:{}", opname, event.opcode(), open_path.as_path().display(), parent_process_id);
                                    ctx_io
                                        .send(EventHeader {
                                            process_id: pid,
                                            parent_process_id,
                                            event_type: EventType::Open,
                                            file_path: open_path.to_str().unwrap_or("").to_string(),
                                            child_count: 0,
                                            native_path: None,
                                        })
                                        .unwrap();
                                    fileobject_to_file_path.insert(fo, open_path);
                                }
                            }
                        } else if event.opcode() == 65 {
                            /*debug!("Opcode: {} code:{}", opname, event.opcode());
                            if let Ok(ofile) = parser.try_parse::<String>("FileKey") {
                                println!("CreateOptions:{}", parser.try_parse::<u32>("CreateOptions").unwrap());
                            } */
                        } else if event.opcode() == 67 || event.opcode() == 68 {
                            // FileIo/Read and FileIo/Write.
                            if let Ok(open_path_fo) = parser.try_parse::<u64>("FileObject") {
                                debug!("Write Opcode: {} code:{}", opname, event.opcode());
                                debug!("Open path file object: {}: ", open_path_fo);

                                let pid = gen_proc(event.process_id());
                                let file_path = fileobject_to_file_path
                                    .get(&open_path_fo)
                                    .unwrap_or(&PathBuf::new())
                                    .clone();
                                if file_path.is_file() {
                                    ctx_io
                                        .send(EventHeader {
                                            process_id: pid,
                                            parent_process_id: *parent_ids.get(&pid).unwrap_or(&0),
                                            event_type: if event.opcode() == 67 {
                                                EventType::Read
                                            } else {
                                                EventType::Write
                                            },
                                            file_path: file_path.to_string_lossy().to_string(),
                                            child_count: 0,
                                            native_path: None,
                                        })
                                        .unwrap();
                                }
                            }
                        } else if event.opcode() == 70
                            || (event.opcode() == 69
                                && matches!(parser.try_parse::<u32>("InfoClass"), Ok(13 | 64))
                                && parser
                                    .try_parse::<u32>("ExtraInfo")
                                    .is_ok_and(|disposition| disposition & 1 != 0))
                        {
                            // FileIo/Delete (70), or SetInfo (69) requesting
                            // FileDispositionInformation{,Ex} with DELETE set.
                            // Keep the cached path: it may no longer exist on disk.
                            if let Ok(file_object) = parser.try_parse::<u64>("FileObject") {
                                if let Some(file_path) = fileobject_to_file_path.get(&file_object) {
                                    let pid = gen_proc(event.process_id());
                                    ctx_io
                                        .send(EventHeader {
                                            process_id: pid,
                                            parent_process_id: *parent_ids.get(&pid).unwrap_or(&0),
                                            event_type: EventType::Delete,
                                            file_path: file_path.to_string_lossy().to_string(),
                                            child_count: 0,
                                            native_path: None,
                                        })
                                        .unwrap();
                                }
                            }
                        }
                    }
                }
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
        let b = builder
            .enable(self.process_provider.take().unwrap())
            .enable(self.file_init_io_provider.take().unwrap());
        let o = b.start();
        if let Err(e) = o {
            log::error!("Error: {:?}", e);
            return Err(TraceError::from(e));
        }
        let (trace, handle) = o.unwrap();
        self.processing_thread = Some(std::thread::spawn(move || {
            if let Err(e) = KernelTrace::process_from_handle(handle) {
                log::error!("Error processing trace: {:?}", e);
            }
        }));
        self.kernel_trace = Some(trace);
        Ok(())
    }
    pub fn try_stop(&mut self) -> Result<(), TraceError> {
        if let Some(kt) = self.kernel_trace.take() {
            // Stop the session before closing the consumer so buffered events are
            // delivered. Keep callback data alive until ProcessTrace has returned.
            if let Err(e) = trace::stop_trace_by_name(&kt.trace_name().to_string_lossy()) {
                log::error!("Unable to flush trace: {:?}", e);
                let _ = kt.stop();
                if let Some(thread) = self.processing_thread.take() {
                    let _ = thread.join();
                }
                return Err(e.into());
            }
            if let Some(thread) = self.processing_thread.take() {
                thread
                    .join()
                    .map_err(|_| TraceError::Backend("ETW reader thread panicked".into()))?;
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
    #[test]
    fn it_works() {}
}
