use std::collections::BTreeSet;
use std::env::current_exe;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossbeam::channel::unbounded;
use eyre::{bail, Context, Result};
use ignore::gitignore::Gitignore;
use notify::{Config, Event, EventKind, RecursiveMode, Watcher};
use tupdb::db::{create_dirpathbuf_temptable, start_tup_connection, RowType, TupConnection};
use tupdb::queries::LibSqlQueries;
use tupparser::buffers::{BufferObjects, PathBuffers};

use crate::cancellation;
use crate::parse::{insert_path, remove_path_tx, CrossRefMaps};
use crate::scan::{build_ignore, scan_root, TUP_CONFIG};
use crate::TermProgress;

const MONITOR_LOCK: &str = ".tup/mon_lock";
const WORKSPACE_LOCK: &str = ".tup/workspace_lock";
const READY_LOCK: &str = ".tup/mon_ready";
const CONTROL_LOCK: &str = ".tup/mon_control";
const MONITOR_LOG: &str = ".tup/monitor.log";
const SYNC_PREFIX: &str = "monitor-sync-";
const SYNC_TIMEOUT: Duration = Duration::from_secs(1);
const SYNC_POLL: Duration = Duration::from_millis(10);
const POLL: Duration = Duration::from_millis(250);

#[derive(clap::Subcommand)]
pub(crate) enum MonitorAction {
    /// Start the monitor in the background.
    Start,
    /// Show the monitor status for this workspace.
    Status,
    /// Stop the monitor for this workspace.
    Stop,
    #[command(hide = true)]
    Run,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    Stopped,
    Starting,
    Running,
}

pub(crate) fn dispatch(root: &Path, pool_size: u32, action: MonitorAction) -> Result<()> {
    match action {
        MonitorAction::Start => start(root, pool_size),
        MonitorAction::Status => {
            print_state(root, state(root)?);
            Ok(())
        }
        MonitorAction::Stop => stop(root),
        MonitorAction::Run => run(root, pool_size).inspect_err(|err| eprintln!("Monitor: {err:#}")),
    }
}

fn open_lock(root: &Path, name: &str) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(name))
}

pub(crate) fn open_workspace_lock(root: &Path) -> io::Result<File> {
    open_lock(root, WORKSPACE_LOCK)
}

fn acquire(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

fn locked(path: &Path) -> io::Result<bool> {
    match OpenOptions::new().write(true).open(path) {
        Ok(file) => Ok(!acquire(&file)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn state(root: &Path) -> Result<State> {
    if locked(&root.join(READY_LOCK))? {
        return Ok(State::Running);
    }
    if locked(&root.join(MONITOR_LOCK))? {
        return Ok(State::Starting);
    }
    Ok(State::Stopped)
}

pub(crate) fn lock_stopped(root: &Path) -> Result<File> {
    let control = open_lock(root, CONTROL_LOCK)?;
    if !acquire(&control)? || state(root)? != State::Stopped {
        bail!("The workspace monitor is active. Run 'tuporc monitor stop' before reinitializing.");
    }
    Ok(control)
}

fn print_state(root: &Path, state: State) {
    let status = match state {
        State::Stopped => "stopped",
        State::Starting => "starting",
        State::Running => "running",
    };
    println!("Workspace monitor is {status} in {}", root.display());
}

pub(crate) fn synchronize(root: &Path) -> Result<Option<Duration>> {
    if state(root)? != State::Running {
        return Ok(None);
    }

    // The request goes through the same filesystem watcher as source changes.
    // The monitor acknowledges it only after committing preceding events.
    let started = Instant::now();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let name = format!("{SYNC_PREFIX}{}-{nonce}.request", std::process::id());
    let request = root.join(".tup").join(name);
    let reply = request.with_extension("ack");
    File::create_new(&request)?;
    while started.elapsed() < SYNC_TIMEOUT {
        if reply.is_file() {
            let _ = fs::remove_file(&reply);
            return Ok(Some(started.elapsed()));
        }
        thread::sleep(SYNC_POLL);
    }
    let _ = fs::remove_file(&request);
    let _ = fs::remove_file(&reply);
    Ok(None)
}

fn start(root: &Path, pool_size: u32) -> Result<()> {
    #[cfg(windows)]
    crate::elevation::require_unelevated()?;
    let control = open_lock(root, CONTROL_LOCK)?;
    control.lock()?;
    let current = state(root)?;
    if current != State::Stopped {
        print_state(root, current);
        return Ok(());
    }

    start_tup_connection(1)?
        .get()?
        .execute("DELETE FROM MESSAGES WHERE message = 'QUIT'", [])?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(MONITOR_LOG))?;
    let exe = current_exe()?;
    #[cfg(windows)]
    let exe = crate::elevation::stage_background_executable(
        &exe,
        &root.join(".tup/monitor-bin"),
        "tuporc-monitor-",
    )
    .wrap_err("Could not stage the workspace monitor executable")?;
    let mut command = Command::new(&exe);
    command
        .args(["--db-pool-size", &pool_size.to_string(), "monitor", "run"])
        .current_dir(root)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log));
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use std::os::windows::process::CommandExt;
        use windows::Win32::Foundation::{
            SetHandleInformation, HANDLE, HANDLE_FLAGS, HANDLE_FLAG_INHERIT,
        };
        use windows::Win32::System::Threading::CREATE_NO_WINDOW;

        // Only the redirected files should reach the detached child, even if
        // the terminal or test harness made our own standard handles inheritable.
        for handle in [
            io::stdin().as_raw_handle(),
            io::stdout().as_raw_handle(),
            io::stderr().as_raw_handle(),
        ] {
            let handle = HANDLE(handle as isize);
            if !handle.is_invalid() {
                unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT.0, HANDLE_FLAGS(0))? };
            }
        }
        command.creation_flags(CREATE_NO_WINDOW.0);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }

    let mut child = command
        .spawn()
        .inspect_err(|_| {
            #[cfg(windows)]
            let _ = fs::remove_file(&exe);
        })
        .wrap_err("Could not launch the workspace monitor")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait()? {
            bail!("Workspace monitor exited during startup ({status}). See {MONITOR_LOG}.");
        }
        let current = state(root)?;
        if current == State::Running || (current == State::Starting && Instant::now() >= deadline) {
            print_state(root, current);
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("Workspace monitor did not acquire its lock. See {MONITOR_LOG}.");
        }
        thread::sleep(POLL);
    }
}

fn stop(root: &Path) -> Result<()> {
    let control = open_lock(root, CONTROL_LOCK)?;
    control.lock()?;
    if state(root)? != State::Stopped {
        start_tup_connection(1)?
            .get()?
            .execute("INSERT INTO MESSAGES (message) VALUES ('QUIT')", [])?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while state(root)? != State::Stopped {
            if Instant::now() >= deadline {
                bail!("Stop requested, but the workspace monitor is still exiting. See {MONITOR_LOG}.");
            }
            thread::sleep(POLL);
        }
    }
    print_state(root, State::Stopped);
    Ok(())
}

fn should_stop(conn: &TupConnection) -> Result<bool> {
    let quit: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM MESSAGES WHERE message = 'QUIT')",
        [],
        |row| row.get(0),
    )?;
    if quit {
        conn.execute("DELETE FROM MESSAGES WHERE message = 'QUIT'", [])?;
    }
    Ok(quit || cancellation::requested())
}

fn run(root: &Path, pool_size: u32) -> Result<()> {
    #[cfg(windows)]
    crate::elevation::require_unelevated()?;
    let active = open_lock(root, MONITOR_LOCK)?;
    if !acquire(&active)? {
        bail!("A monitor already owns this workspace");
    }

    let workspace_lock = open_workspace_lock(root)?;
    let pool = start_tup_connection(pool_size)?;
    let mut conn = pool.get()?;
    let mut ignore = build_ignore(root)?;
    let (send, events) = unbounded();
    let mut watcher = notify::RecommendedWatcher::new(
        move |event| {
            let _ = send.send(event);
        },
        Config::default(),
    )?;
    watcher.watch(root, RecursiveMode::Recursive)?;

    while !acquire(&workspace_lock)? {
        if should_stop(&conn)? {
            return Ok(());
        }
        thread::sleep(POLL);
    }
    if should_stop(&conn)? {
        return Ok(());
    }
    drop(conn);
    let progress = TermProgress::new("Scanning workspace for monitor");
    scan_root(root, pool.clone(), &progress)?;
    conn = pool.get()?;
    create_dirpathbuf_temptable(&mut conn)?;
    let ready = open_lock(root, READY_LOCK)?;
    ready.lock()?;
    workspace_lock.unlock()?;
    println!("Monitoring {}", root.display());

    let buffer = BufferObjects::new(root.to_path_buf());
    let mut changes = Changes::default();
    while !should_stop(&conn)? {
        loop {
            let event = if changes.is_empty() {
                events.recv_timeout(POLL).ok()
            } else {
                events.try_recv().ok()
            };
            let Some(event) = event else { break };
            collect_changes(event, root, &ignore, &mut changes);
            // A continuously active workspace must not delay a stop request.
            if !changes.is_empty() {
                break;
            }
            if should_stop(&conn)? {
                return Ok(());
            }
        }
        for event in events.try_iter().take(1024) {
            collect_changes(event, root, &ignore, &mut changes);
        }
        if changes.is_empty() {
            continue;
        }
        if !acquire(&workspace_lock)? {
            thread::sleep(POLL);
            continue;
        }

        if !changes.rescan && !changes.paths.is_empty() {
            changes.rescan = apply_changes(&mut conn, root, &buffer, &changes.paths)?;
        }
        if changes.rescan {
            ignore = build_ignore(root)?;
            drop(conn);
            scan_root(root, pool.clone(), &progress)?;
            conn = pool.get()?;
            create_dirpathbuf_temptable(&mut conn)?;
        }
        for request in changes.requests {
            // A timed-out updater may already have removed its request.
            if let Err(error) = fs::rename(&request, request.with_extension("ack")) {
                if error.kind() != io::ErrorKind::NotFound {
                    log::warn!("Could not acknowledge monitor request: {error}");
                }
            }
        }
        changes = Changes::default();
        workspace_lock.unlock()?;
    }
    Ok(())
}

#[derive(Default)]
struct Changes {
    paths: BTreeSet<PathBuf>,
    requests: BTreeSet<PathBuf>,
    rescan: bool,
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.paths.is_empty() && self.requests.is_empty() && !self.rescan
    }
}

fn collect_changes(
    event: notify::Result<Event>,
    root: &Path,
    ignore: &Gitignore,
    changes: &mut Changes,
) {
    let event = match event {
        Ok(event) => event,
        Err(error) => {
            log::warn!("Workspace watch failed: {error}");
            changes.rescan = true;
            return;
        }
    };
    changes.rescan |= event.need_rescan();
    for absolute in event.paths {
        let Ok(path) = absolute.strip_prefix(root) else {
            continue;
        };
        if path.starts_with(".tup") {
            if matches!(event.kind, EventKind::Any | EventKind::Create(_))
                && path.parent() == Some(Path::new(".tup"))
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(SYNC_PREFIX) && name.ends_with(".request"))
            {
                changes.requests.insert(absolute);
            }
            continue;
        }
        if !matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
        ) {
            continue;
        }
        if path == Path::new(".tupignore") || path == Path::new(TUP_CONFIG) {
            changes.rescan = true;
        } else if !path.as_os_str().is_empty()
            && !ignore
                .matched_path_or_any_parents(path, absolute.is_dir())
                .is_ignore()
        {
            changes.paths.insert(Path::new(".").join(path));
        }
    }
}

fn apply_changes(
    conn: &mut TupConnection,
    root: &Path,
    buffer: &BufferObjects,
    pending: &BTreeSet<PathBuf>,
) -> Result<bool> {
    let tx = conn.transaction()?;
    let mut paths = CrossRefMaps::default();
    for path in pending {
        let existing = match tx.fetch_node_by_path(path) {
            Ok(node) => Some(node),
            Err(error) if error.is_query_returned_no_rows() => None,
            Err(error) => return Err(error.into()),
        };
        let absolute = root.join(path);
        let metadata = match fs::symlink_metadata(&absolute) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        // Let the existing scanner reconcile directory subtrees and missing generated outputs.
        if metadata.as_ref().is_some_and(|metadata| metadata.is_dir())
            || existing
                .as_ref()
                .is_some_and(|node| matches!(node.get_type(), RowType::Dir | RowType::DirGen))
            || (metadata.is_none()
                && existing
                    .as_ref()
                    .is_some_and(|node| node.get_type().is_generated()))
        {
            return Ok(true);
        }
        if metadata.is_some() {
            let (kind, source) = match existing {
                Some(node) if node.get_type().is_generated() => {
                    (*node.get_type(), tx.fetch_node_srcid(node.get_id())?)
                }
                Some(node) => (*node.get_type(), -1),
                None if path
                    .file_name()
                    .is_some_and(|name| crate::is_tupfile(name.to_string_lossy())) =>
                {
                    (RowType::TupF, -1)
                }
                None => (RowType::File, -1),
            };
            let descriptor = buffer.add_abs(&absolute)?;
            insert_path(&tx, buffer, &descriptor, &mut paths, kind, source)?;
        } else if existing.is_some() {
            remove_path_tx(&tx, path)?;
        }
    }
    tx.commit()?;
    Ok(false)
}
