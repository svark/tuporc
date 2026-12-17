use crate::{DynDepTracker, EventHeader, EventType, TraceError};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// Deduplicated accesses under the requested build root, using relative paths.
#[derive(Debug, Default)]
pub struct FileAccesses {
    /// Files opened, read, or mapped by the command and its descendants.
    pub reads: BTreeSet<PathBuf>,
    /// Files changed by the command and its descendants.
    pub writes: BTreeSet<PathBuf>,
}

impl FileAccesses {
    fn collect(
        events: impl IntoIterator<Item = EventHeader>,
        child_id: Option<u32>,
        root: &Path,
    ) -> Self {
        let mut accesses = Self::default();
        let Some(child_id) = child_id else {
            return accesses;
        };
        // Select the lifetime from buffered events, even for commands that
        // have already exited before spawn returned their PID.
        let mut generation = None;
        for event in events {
            if event.get_parent_process_id() != child_id {
                continue;
            }
            let event_generation = event.get_parent_process_gen();
            if *generation.get_or_insert(event_generation) != event_generation {
                continue;
            }
            let Ok(relative) = event.get_path().strip_prefix(root) else {
                continue;
            };
            match event.get_event_type() {
                EventType::Open | EventType::Read | EventType::MapFile => {
                    accesses.reads.insert(relative.to_path_buf());
                }
                EventType::Write
                | EventType::Delete
                | EventType::CreateOrOverwrite
                | EventType::ExclusiveCreate
                | EventType::ExclusiveUnlink => {
                    accesses.writes.insert(relative.to_path_buf());
                }
                _ => {}
            }
        }
        accesses
    }
}

/// Collects file accesses for a child command across platform tracing backends.
///
/// Start before spawning the command, then call `finish` after waiting for it.
/// Stop also runs on drop. Descendants still running at `finish` are detached
/// from tracing; callers must wait for relevant background work themselves.
pub struct FileAccessTracker {
    stop: Option<Box<dyn FnOnce() -> Result<(), TraceError> + Send>>,
    events: crossbeam_channel::Receiver<EventHeader>,
    #[cfg(windows)]
    _guard: std::sync::MutexGuard<'static, ()>,
}

impl FileAccessTracker {
    /// Trace descendants of `root_process_id`, usually `std::process::id()`.
    pub fn start(root_process_id: u32) -> Result<Self, TraceError> {
        Self::start_with(|sender| {
            let mut tracker = DynDepTracker::build(root_process_id, sender);
            tracker.start_and_process()?;
            Ok(move || tracker.try_stop())
        })
    }

    /// Start a tracing backend that sends events and returns a stop-and-drain callback.
    pub fn start_with<S>(
        start: impl FnOnce(crossbeam_channel::Sender<EventHeader>) -> Result<S, TraceError>,
    ) -> Result<Self, TraceError>
    where
        S: FnOnce() -> Result<(), TraceError> + Send + 'static,
    {
        #[cfg(windows)]
        static SESSION: std::sync::Mutex<()> = std::sync::Mutex::new(());
        #[cfg(windows)]
        let guard = SESSION.lock().unwrap_or_else(|e| e.into_inner());
        let (sender, events) = crossbeam_channel::unbounded();
        let stop = start(sender)?;
        Ok(Self {
            stop: Some(Box::new(stop)),
            events,
            #[cfg(windows)]
            _guard: guard,
        })
    }

    /// Stop, drain buffered events, and collect accesses belonging to `child_id`.
    ///
    /// `None` is useful for cleaning up after spawn failure. Accesses outside
    /// `root` are excluded. Returns an error if the backend reports lost events.
    pub fn finish(
        mut self,
        child_id: Option<u32>,
        root: &Path,
    ) -> Result<FileAccesses, TraceError> {
        self.stop.take().unwrap()()?;
        let root = dunce::canonicalize(root)?;
        Ok(FileAccesses::collect(
            self.events.try_iter(),
            child_id,
            &root,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(pid: u32, owner: u32, generation: u32, kind: EventType, path: PathBuf) -> EventHeader {
        EventHeader::new(
            (pid as i64) << 32,
            ((owner as i64) << 32) | generation as i64,
            kind,
            path.to_string_lossy().into_owned(),
            0,
        )
    }

    #[test]
    fn isolates_commands_and_keeps_descendant_accesses_under_root() {
        let root = dunce::canonicalize(std::env::temp_dir()).unwrap();
        let input = root.join("input");
        let output = root.join("output");
        let events = vec![
            event(10, 10, 1, EventType::Open, input.clone()),
            event(11, 10, 1, EventType::Read, input),
            event(11, 10, 1, EventType::MapFile, root.join("mapped")),
            event(11, 10, 1, EventType::Write, output),
            event(11, 10, 1, EventType::Delete, root.join("deleted")),
            event(20, 20, 1, EventType::Read, root.join("unrelated")),
            event(
                11,
                10,
                1,
                EventType::Read,
                root.parent().unwrap().join("outside"),
            ),
        ];
        let tracker = FileAccessTracker::start_with(|sender| {
            Ok(move || {
                for event in events {
                    sender.send(event).unwrap();
                }
                Ok(())
            })
        })
        .unwrap();
        let accesses = tracker.finish(Some(10), &root).unwrap();
        assert_eq!(
            accesses.reads,
            BTreeSet::from([PathBuf::from("input"), PathBuf::from("mapped")])
        );
        assert_eq!(
            accesses.writes,
            BTreeSet::from([PathBuf::from("output"), PathBuf::from("deleted")])
        );
    }

    #[test]
    fn does_not_merge_a_reused_pid_with_the_original_command() {
        let root = std::env::temp_dir().join("tupetw-generation-test");
        let events = vec![
            event(10, 10, 7, EventType::ProcessCreation, PathBuf::new()),
            event(11, 10, 7, EventType::Read, root.join("original")),
            event(10, 10, 8, EventType::Read, root.join("reused")),
        ];
        let accesses = FileAccesses::collect(events, Some(10), &root);
        assert_eq!(accesses.reads, BTreeSet::from([PathBuf::from("original")]));
    }
}

impl Drop for FileAccessTracker {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            if let Err(error) = stop() {
                log::error!("Unable to stop file access tracker: {error}");
            }
        }
    }
}
