use std::env::{current_dir, current_exe};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::Duration;

use crate::parse::{cancel_flag, CrossRefMaps};
use crate::scan::scan_root;
use crate::{TermProgress, BUILD_LOCK_PATH};
use crossbeam::channel::Receiver;
use eyre::{Report, Result};
use tupdb::db::{start_tup_connection, start_io_connection, RowType, TupConnection, TupTransaction};
//use fs2::FileExt;
use ignore::gitignore::Gitignore;
use indicatif::ProgressBar;
use notify::{event, Config, Event, EventKind, RecursiveMode, Watcher};
use tupdb::inserts::LibSqlInserts;
use tupdb::queries::LibSqlQueries;
use tupparser::buffers::{BufferObjects, PathBuffers};

pub(crate) struct WatchObject {
    root: PathBuf,
    ign: Gitignore,
    db_pool_size: u32
}

impl WatchObject {
    pub fn new(root: PathBuf, ign: Gitignore) -> Self {
        WatchObject {
            root: root.clone(),
            ign,
            db_pool_size: tupdb::db::MAX_CONNECTIONS,
        }
    }
    pub fn start(&mut self) -> Result<()> {
        monitor(&self.root, self.ign.clone(), self.db_pool_size)?;
        Ok(())
    }
    pub fn stop(&mut self) -> Result<()> {
        stop_monitor()?;
        Ok(())
    }
}

fn fetch_latest_id(conn: &TupConnection, table: &str, id: &str) -> Result<i64> {
    let sql = format!("SELECT MAX({}) from {}", id, table);
    let mut stmt = conn.prepare(sql.as_str())?;
    let mut rows = stmt.query([])?;
    let row = rows.next()?.expect("no rows returned");
    let id: i64 = row.get(0)?;
    Ok(id)
}

fn fetch_latest_ids(
    conn: &TupConnection,
    table: &str,
    id: &str,
    current_id: i64,
) -> Result<Vec<i64>> {
    let sql = format!("SELECT {id} from {table} where {id} > {current_id}");
    let mut stmt = conn.prepare(sql.as_str())?;
    let mut rows = stmt.query([])?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        ids.push(id);
        //Ok(id)
    }
    Ok(ids)
}

fn fetch_message(conn: &TupConnection, message_id: i64) -> Result<String> {
    let message: String = conn.query_row(
        "SELECT message from Messages where id = ? ",
        [message_id],
        |r| Ok(r.get(0)?),
    )?;
    Ok(message)
}

fn is_file_locked_for_write<P: AsRef<Path>>(path: P) -> Result<bool> {
    let file = OpenOptions::new().write(true).open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(false),
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

fn monitor(root: &Path, ign: Gitignore, db_pool_size: u32) -> Result<()> {
    let config = Config::default().with_poll_interval(Duration::from_millis(1000));
    let lock_file_path = root.join(".tup/mon_lock");
    let mut file = OpenOptions::new()
        .write(true)
        .create(true) // Create the file if it doesn't exist
        .open(lock_file_path)?;
    // Apply an exclusive lock
    file.try_lock().map_err(|e| {
        println!("Monitor was already started");
        e
    })?;
    let (path_sender, path_receiver) = crossbeam::channel::unbounded();
    // Write to the file
    writeln!(
        file,
        "Exclusive write access by process :{}",
        current_exe().unwrap().display()
    )?;
    println!(
        "Monitoring filesystem for changes at tup root: {}",
        current_dir()?.display()
    );
    let root = current_dir()?;
    let root_sz = root.components().count();
    let watch_handler = move |e: notify::Result<Event>| {
        if let Ok(event) = e {
            match event.kind {
                EventKind::Modify(_) | EventKind::Create(event::CreateKind::File) => {
                    for path in event.paths.into_iter() {
                        if path
                            .file_name()
                            .iter()
                            .find(|&&item| item.eq(std::ffi::OsStr::new("db-wal")))
                            .is_some()
                        {
                            continue;
                        }
                        if !is_ignorable(&path, &ign, false) {
                            log::debug!("File added to list: {:?}", path);
                            path_sender
                                .send((path.into_iter().skip(root_sz).collect::<PathBuf>(), 1))
                                .unwrap();
                        }
                    }
                }
                EventKind::Remove(event::RemoveKind::File) => {
                    for path in event.paths.into_iter() {
                        if !is_ignorable(&path, &ign, false) {
                            log::debug!("File removed to list: {:?}", path);
                            path_sender
                                .send((path.into_iter().skip(root_sz).collect::<PathBuf>(), 0))
                                .unwrap();
                        }
                    }
                }
                EventKind::Remove(event::RemoveKind::Folder) => {
                    for path in event.paths.into_iter() {
                        if !is_ignorable(&path, &ign, true) {
                            log::debug!("File removed to list: {:?}", path);
                            path_sender
                                .send((path.into_iter().skip(root_sz).collect::<PathBuf>(), 0))
                                .unwrap();
                        }
                    }
                }
                _ => {}
            }
        } else {
            log::warn!("error in event: {:?}", e.err().unwrap());
        }
    };
    let cancelled = cancel_flag().clone();
    let (stop_sender, stop_receiver) = crossbeam::channel::bounded(0);
    let stop_sender_clone = stop_sender.clone();
    {
        let cancelled = cancelled.clone();
        let stop_sender_clone = stop_sender_clone.clone();
        std::thread::spawn(move || {
            while !cancelled.load(std::sync::atomic::Ordering::Relaxed) {
                sleep(Duration::from_millis(100));
            }
            let _ = stop_sender_clone.send(());
        });
    }
    let connection_pool = start_tup_connection(db_pool_size)?;
    let term_progress = TermProgress::new("Full scan underway..");
    scan_root(root.as_path(), connection_pool.clone(), &term_progress)?;
    crossbeam::scope(|s| -> Result<()> {
        let mut watcher = notify::RecommendedWatcher::new(watch_handler, config)
            .expect("Failed to create watcher");
        watcher.watch(root.as_path(), RecursiveMode::Recursive)?;
        let custom_spawn_handler = |thread_builder: rayon::ThreadBuilder| {
            // Spawn a thread with a custom name and execute the logic
            let builder = s.builder();
            let builder = if let Some(name) = thread_builder.name() {
                builder.name(name.to_string())
            } else {
                builder
            };
            let builder = if let Some(stack_size) = thread_builder.stack_size() {
                builder.stack_size(stack_size)
            } else {
                builder
            };

            builder
                .spawn(|_| {
                    thread_builder.run() // Execute the thread's main logic
                })
                .map(|_| ())
        };

        let thread_builder = rayon::ThreadPoolBuilder::new()
            .spawn_handler(custom_spawn_handler)
            .thread_name(|i| format!("tup-monitor-thread-{}", i));
        let thread_pool = thread_builder.build().unwrap();
        let pb_main = term_progress.get_main();
        {
            let connection_pool = connection_pool.clone();
            let path_receiver = path_receiver.clone();
            let term_progress = term_progress.clone();
            let stop_receiver = stop_receiver.clone();
            let pb_main = pb_main.clone();
            let root = root.clone();
            thread_pool.spawn(move || {
                let mut conn = connection_pool.get().expect("failed to get connection");
                let generation_id =
                    fetch_latest_id(&conn, "MONITORED_FILES", "generation_id").unwrap_or(1);
                run_monitor(
                    path_receiver,
                    root,
                    &mut conn,
                    term_progress,
                    stop_receiver,
                    generation_id,
                    //    end_watch,
                    pb_main,
                )
                .expect("failed to run monitor");
            })
        }
        let stop_receiver = stop_receiver.clone();
        let term_progress = term_progress.clone();
        thread_pool.spawn(move || loop {
            sleep(Duration::from_secs(1));
            if let Ok(()) = stop_receiver.try_recv() {
                term_progress.abandon(&pb_main, "Ctrl-c received");
                watcher.unwatch(root.as_path()).unwrap();
            }
        });
        Ok(())
    })
    .expect("failed to spawn thread")?;
    Ok(())
}

fn run_monitor(
    path_receiver: Receiver<(PathBuf, i32)>,
    root: PathBuf,
    conn: &mut TupConnection,
    term_progress: TermProgress,
    stop_receiver: Receiver<()>,
    mut generation_id: i64,
    // mut watcher: ReadDirectoryChangesWatcher,
    pb_main: ProgressBar,
) -> Result<()> {
    let current_id: i64 = 0;
    let mut build_in_progess = false;
    pb_main.println("Full scan complete");
    let pb = term_progress.pb_main.clone();
    let pb = pb.with_message("Monitoring filesystem for changes");
    tupdb::db::create_dirpathbuf_temptable(conn)?;
    let bo = BufferObjects::new(root);
    let mut cross_ref_maps = CrossRefMaps::default();
    let mut update_nodes = |tx: &TupTransaction, path: &Path, added: bool| -> Result<()> {
        if added {
            let pd = bo
                .add_abs(path)
                .expect("failed to add path to buffer objects");
            crate::parse::insert_path(tx, &bo, &pd, &mut cross_ref_maps, RowType::File, -1)?;
        } else {
            crate::parse::remove_path_tx(tx, &path)?;
        }
        Ok(())
    };
    loop {
        sleep(Duration::from_secs(5));
        pb.tick();
        let end_watch = if let Ok(()) = stop_receiver.try_recv() {
            term_progress.abandon(&pb, "Ctrl-c received");
            true
        } else {
            poll_for_new_messages(conn, &term_progress, current_id, &pb)?
        };
        if end_watch {
            break;
        }
        let build_in_progess_new_stat =
            is_file_locked_for_write(BUILD_LOCK_PATH).unwrap_or(false);
        if build_in_progess != build_in_progess_new_stat {
            if !build_in_progess_new_stat {
                let tx = conn.transaction()?;
                let monitored_files = tx.fetch_monitored_files(generation_id)?;
                tx.execute("DELETE from MONITORED_FILES", ())?;
                for (path, added) in monitored_files {
                    update_nodes(&tx, &Path::new(path.as_str()), added)?;
                }
                tx.commit()?;
            }
            generation_id += 1;
            build_in_progess = build_in_progess_new_stat;
        }
        let mut pending = Vec::new();
        while let Ok((path, added)) = path_receiver.try_recv() {
            pending.push((path, added));
        }
        if pending.is_empty() {
            continue;
        }
        let tx = conn.transaction()?;
        for (path, added) in pending {
            if build_in_progess_new_stat {
                tx.insert_monitored(
                    path.as_path().to_string_lossy().as_ref(),
                    generation_id,
                    added as _,
                )
                .expect("failed to add monitored file to db");
            } else {
                update_nodes(&tx, &path, added == 1)?;
            }
        }
        tx.commit()?;
    }
    Ok(())
}

fn poll_for_new_messages(
    conn: &TupConnection,
    term_progress: &TermProgress,
    mut current_id: i64,
    pb: &ProgressBar,
) -> Result<bool, Report> {
    let mut end_watch = false;
    let latest_ids = fetch_latest_ids(&conn, "MESSAGES", "id", current_id).unwrap_or(Vec::new());
    for latest_id in latest_ids.iter() {
        current_id = *latest_id;
        let latest_message = fetch_message(&conn, current_id)?;
        if latest_message.eq("QUIT") {
            end_watch = true;
            term_progress.abandon(&pb, "Quit message received");
            break;
        }
    }
    if !latest_ids.is_empty() {
        conn.execute("DELETE from messages", ())?;
    }
    Ok(end_watch)
}

fn is_ignorable<P: AsRef<Path>>(path: P, ign: &Gitignore, is_dir: bool) -> bool {
    ign.matched(path.as_ref(), is_dir).is_ignore()
}

fn stop_monitor() -> Result<()> {
    let conn = start_io_connection(1)?;
    conn.get()?
        .execute("INSERT INTO messages (message) VALUES ('QUIT')", [])?;
    Ok(())
}

pub(crate) fn is_monitor_running() -> bool {
    let lock_file_path = current_dir().unwrap().join(".tup/mon_lock");
    is_file_locked_for_write(lock_file_path).unwrap_or(false)
}
