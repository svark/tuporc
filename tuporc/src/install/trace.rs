use super::*;
#[cfg(windows)]
use crate::elevation::TraceSession;
use std::time::Instant;
#[cfg(not(windows))]
use tupetw::DynDepTracker as TraceSession;
use tupetw::{EventHeader, EventType};

#[derive(Default)]
pub(crate) struct Observations {
    pub reads: BTreeMap<String, u8>,
    pub writes: BTreeSet<String>,
    pub deletes: BTreeSet<String>,
    pub listings: BTreeSet<String>,
    pub uncertain: bool,
}

fn relative(root: &Path, path: &Path) -> Result<Option<String>> {
    let mut parts = path.components();
    for expected in root.components() {
        let Some(actual) = parts.next() else {
            return Ok(None);
        };
        if actual != expected
            && !(cfg!(windows)
                && actual
                    .as_os_str()
                    .eq_ignore_ascii_case(expected.as_os_str()))
        {
            return Ok(None);
        }
    }
    let rel = parts.as_path();
    if rel
        .components()
        .any(|p| !matches!(p, std::path::Component::Normal(_)))
    {
        bail!("Invalid workspace trace path {path:?}");
    }
    Ok(Some(slash(rel)?))
}

pub(super) fn classify(
    root: &Path,
    ignore: &ignore::gitignore::Gitignore,
    pid: u32,
    events: &[EventHeader],
) -> Result<Observations> {
    let generation = events.iter().rev().find(|e| {
        e.get_event_type() == EventType::ProcessCreation
            && e.get_process_id() == pid
            && e.get_parent_process_id() == pid
            && e.get_process_gen() == e.get_parent_process_gen()
    }).ok_or_else(|| eyre!(
        "No traced shell process start for PID {pid}. Check the tracing backend and run 'tuporc install'"
    ))?.get_process_gen();
    let mut started = HashSet::new();
    let mut finished = HashSet::new();
    let mut drained = false;
    let mut seen = Observations::default();
    let mut external = 0;
    #[cfg(windows)]
    let canonical_root = root.canonicalize()?;
    #[cfg(windows)]
    let mut names = HashMap::<String, String>::new();
    for e in events
        .iter()
        .filter(|e| e.get_parent_process_id() == pid && e.get_parent_process_gen() == generation)
    {
        let process = (e.get_process_id(), e.get_process_gen());
        let kind = e.get_event_type();
        match kind {
            EventType::ProcessCreation => {
                started.insert(process);
                continue;
            }
            EventType::ProcessDeletion => {
                finished.insert(process);
                drained = e.get_child_cnt() == 0;
                continue;
            }
            _ => {}
        }
        if !started.contains(&process) {
            bail!("Unmatched install process in trace for shell {pid}");
        }
        let relative_path = relative(root, e.get_path())?;
        #[cfg(windows)]
        let relative_path = if relative_path.is_none() {
            // ETW may report the resolved workspace path through a junction.
            if let Some(resolved) = canonical_root
                .to_str()
                .and_then(|p| p.strip_prefix(r"\\?\"))
            {
                relative(Path::new(resolved), e.get_path())?
            } else {
                None
            }
        } else {
            relative_path
        };
        let Some(path) = relative_path else {
            external += 1;
            continue;
        };
        if !path.is_empty()
            && (Path::new(&path)
                .components()
                .any(|p| p.as_os_str().eq_ignore_ascii_case(".tup"))
                || ignore
                    .matched_path_or_any_parents(&path, root.join(&path).is_dir())
                    .is_ignore())
        {
            log::debug!("Ignoring excluded install path {path}");
            continue;
        }
        // Use on-disk casing for both the scan and the ownership index.
        #[cfg(windows)]
        let path = if let Some(name) = names.get(&path) {
            name.clone()
        } else {
            let actual = manifest::safe(root, &path)?;
            let name = if actual.try_exists()? {
                slash(actual.canonicalize()?.strip_prefix(&canonical_root)?)?
            } else {
                path.clone()
            };
            names.insert(path, name.clone());
            name
        };
        match kind {
            EventType::Read | EventType::MapFile | EventType::Open => {
                let entry = seen.reads.entry(path).or_insert(kind.clone() as u8);
                if kind != EventType::Open {
                    *entry = kind as u8;
                }
            }
            EventType::Write | EventType::CreateOrOverwrite | EventType::ExclusiveCreate => {
                seen.writes.insert(path);
            }
            EventType::Delete | EventType::ExclusiveUnlink => {
                seen.deletes.insert(path);
            }
            EventType::DirectoryEnumeration => {
                seen.listings.insert(path);
            }
            _ => unreachable!(),
        }
    }
    if !drained || finished != started {
        bail!("Incomplete process trace for shell {pid}, generation {generation}. Wait for child processes before exiting the script");
    }
    if external > 0 {
        log::debug!("Excluded {external} external install trace events");
    }
    Ok(seen)
}

// One session per discovery. Keep the child handle alive through the drain so
// another Windows process cannot acquire the shell PID in this session.
pub(crate) fn run(
    root: &Path,
    ignore: &ignore::gitignore::Gitignore,
    c: &Command,
    opts: &ExecOptions,
    db: &Connection,
) -> Result<(std::process::ExitStatus, Observations)> {
    let (tx, rx) = crossbeam::channel::unbounded();
    #[cfg(windows)]
    let mut tracker = TraceSession::start(tx)?;
    #[cfg(not(windows))]
    let mut tracker = {
        let mut tracker = TraceSession::build(std::process::id(), tx);
        #[cfg(target_os = "linux")]
        tracker.start_build_trace()?;
        #[cfg(not(target_os = "linux"))]
        tracker.start_and_process()?;
        tracker
    };
    let mut started = None;
    let result = (|| -> Result<_> {
        let mut cmd = tupcompat::shell(&c.text);
        tupparser::transform::apply_exports(&mut cmd, &c.env);
        cmd.current_dir(root.join(&c.dir));
        if !c.quiet {
            crate::build_log::stdout(format_args!("{}", c.text));
        }
        let start = Instant::now();
        let mut child = cmd
            .spawn()
            .wrap_err("Cannot start the configured install shell")?;
        started = Some(start);
        if let Some(mut stdin) = child.stdin.take() {
            use std::io::Write;
            if let Err(e) = stdin.write_all(c.text.as_bytes()) {
                let _ = child.kill();
                let _ = child.wait();
                return Err(e.into());
            }
        }
        let timeout_start = Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok((child, status));
            }
            if crate::cancellation::requested()
                || (!opts.timeout.is_zero() && timeout_start.elapsed() > opts.timeout)
            {
                let _ = child.kill();
                let _ = child.wait();
                bail!("Install shell cancelled or timed out");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    })();
    let elapsed = started.map(|start| start.elapsed());
    let stopped = tracker.try_stop();
    if let Some(elapsed) = elapsed {
        tupdb::db::record_rule_timing(db, c.id, elapsed)?;
    }
    stopped.wrap_err("Failed to drain install trace")?;
    let (child, status) = result?;
    let events = rx.try_iter().collect::<Vec<_>>();
    let mut seen = classify(root, ignore, child.id(), &events)?;
    if !cfg!(windows) {
        crate::build_log::stderr(format_args!(
            "{}: backend lacks directory enumeration coverage, retrying on each selected installation",
            c.label
        ));
        seen.uncertain = true;
    }
    Ok((status, seen))
}
