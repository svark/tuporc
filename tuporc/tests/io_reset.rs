use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tupdb::db::TupConnectionPool;
use tupdb::inserts::LibSqlInserts;
use tupdb::queries::LibSqlQueries;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn assert_success(output: Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn update_reports_phase_timings_when_requested() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "tuporc-timings-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&fixture.0).unwrap();
    let tuporc = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .args(args)
            .current_dir(&fixture.0)
            .output()
            .unwrap()
    };
    let elapsed_seconds = |field: &str, label: &str| {
        let elapsed = field
            .strip_prefix(label)
            .unwrap()
            .strip_suffix('s')
            .unwrap();
        elapsed.parse::<f64>().unwrap()
    };
    let summary_prefix = "Build timings: ";
    assert_success(tuporc(&["init"]));

    let output = tuporc(&["build"]);
    assert!(!String::from_utf8_lossy(&output.stdout).contains(summary_prefix));
    assert_success(output);

    let output = tuporc(&["install", "--timings", "--log-file", "build.log"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let summary = stdout.lines().last().unwrap();
    let phases: Vec<_> = summary
        .strip_prefix(summary_prefix)
        .unwrap()
        .split(", ")
        .collect();
    assert_eq!(phases.len(), 4, "{summary}");
    let total = elapsed_seconds(phases[3], "total ");
    for (field, label) in phases.iter().zip(["scan ", "parse ", "target runs "]) {
        let elapsed = elapsed_seconds(field, label);
        assert!((0.0..=total).contains(&elapsed), "{summary}");
    }
    let log = fs::read_to_string(fixture.0.join("build.log")).unwrap();
    assert_eq!(
        log.lines().next(),
        Some("Command: tuporc install --timings --log-file build.log")
    );
    assert_eq!(log.lines().last(), Some(summary));
    assert_success(output);

    let output = tuporc(&["build", "--timings", "--skip-scan"]);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Build timings: scan skipped, parse "));
    assert_success(output);

    fs::write(fixture.0.join("Tupfile.lua"), "error('broken Lua rule')\n").unwrap();
    let output = tuporc(&["build", "--timings"]);
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let summary = stdout.lines().last().unwrap();
    assert!(summary.starts_with(summary_prefix), "{stdout}");
    let (phases, total) = summary.rsplit_once(", ").unwrap();
    assert!(phases.ends_with(", target runs not run"), "{stdout}");
    assert!(elapsed_seconds(total, "total ") >= 0.0, "{stdout}");
}

#[cfg(unix)]
#[test]
fn ctrl_c_skips_later_build_phases() {
    struct Running(std::process::Child);

    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn wait_for(mut ready: impl FnMut() -> bool, description: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(
                Instant::now() < deadline,
                "Timed out waiting for {description}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    for interrupt_scan in [true, false] {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path();
        let tuporc = || {
            let mut command = Command::new(env!("CARGO_BIN_EXE_tuporc"));
            command.current_dir(root).env("RAYON_NUM_THREADS", "12");
            command
        };
        assert_success(tuporc().arg("init").output().unwrap());
        let io_path = root.join(".tup/io.db");
        let pool = TupConnectionPool::new(io_path.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        conn.insert_trace("earlier-event", 42, 0, 2, 0).unwrap();

        let gate = if interrupt_scan {
            let config = root.join("tup.config");
            fs::write(&config, "").unwrap();
            assert_success(tuporc().arg("scan").output().unwrap());
            fs::remove_file(&config).unwrap();
            fs::write(
                root.join("Tupfile.lua"),
                "error('parse started after scan interruption')\n",
            )
            .unwrap();
            assert_success(Command::new("mkfifo").arg(&config).output().unwrap());
            // Force a content hash during scan even on filesystems with coarse timestamps.
            rusqlite::Connection::open(root.join(".tup/db"))
                .unwrap()
                .execute_batch(
                    "UPDATE Node SET mtime_ns = -10 WHERE name = 'tup.config';
                     INSERT INTO NODESHA (id, sha)
                         SELECT id, 'previous hash' FROM Node WHERE name = 'tup.config';",
                )
                .unwrap();
            // Opening the writer succeeds only when the scanner opens the FIFO.
            Some(Running(
                Command::new("sh")
                    .args([
                        "-c",
                        "exec 3>tup.config; touch .tup/phase-ready; \
                              while [ ! -e .tup/phase-release ]; do sleep 0.02; done",
                    ])
                    .current_dir(root)
                    .spawn()
                    .unwrap(),
            ))
        } else {
            fs::write(
                root.join("Tupfile.lua"),
                r#"
                assert(io.open(".tup/phase-ready", "w")):close()
                repeat
                    local gate = io.open(".tup/phase-release", "r")
                    if gate then gate:close(); break end
                until false
                tup:rule({}, "echo unexpected > result", {"result"})
            "#,
            )
            .unwrap();
            None
        };
        let mut build = Running(
            tuporc()
                .args(["build", "-k", "--timings", "--log-file", ".tup/cancel.log"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let log_path = root.join(".tup/cancel.log");
        wait_for(|| root.join(".tup/phase-ready").exists(), "phase entry");
        assert_success(
            Command::new("kill")
                .args(["-s", "INT", &build.0.id().to_string()])
                .output()
                .unwrap(),
        );
        wait_for(
            || {
                fs::read_to_string(&log_path)
                    .unwrap_or_default()
                    .contains("Ctrl-C pressed")
            },
            "the Ctrl-C handler",
        );
        fs::write(root.join(".tup/phase-release"), "").unwrap();
        wait_for(
            || build.0.try_wait().unwrap().is_some(),
            "cancelled build exit",
        );
        assert!(!build.0.wait().unwrap().success());
        drop(gate);

        let log = fs::read_to_string(log_path).unwrap();
        assert!(log.contains("Interrupted by user (Ctrl-C)"), "{log}");
        let timings = log
            .lines()
            .find(|line| line.starts_with("Build timings:"))
            .unwrap();
        assert_eq!(timings.contains("parse not run"), interrupt_scan, "{log}");
        assert!(timings.contains("target runs not run"), "{log}");
        assert_eq!(
            conn.fetch_io(42).unwrap(),
            [("earlier-event".to_owned(), 2)]
        );
    }
}

#[test]
fn update_discards_previous_events_only_after_acquiring_the_build_lock() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "tuporc-io-reset-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&fixture.0).unwrap();

    let tuporc = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tuporc"));
        command.current_dir(&fixture.0);
        command
    };
    assert_success(tuporc().arg("init").output().unwrap());

    let database = fixture.0.join(".tup/io.db");
    let pool = TupConnectionPool::new(database.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    conn.insert_trace("stale.obj", 42, 0, 2, 0).unwrap();
    assert_eq!(conn.fetch_io(42).unwrap(), [("stale.obj".to_owned(), 2)]);

    let log = fixture.0.join("build.log");
    fs::write(&log, "previous build").unwrap();
    let update = || {
        tuporc()
            .args(["build", "--log-file", "build.log"])
            .output()
            .unwrap()
    };
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(fixture.0.join(".tup/build_lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let blocked = update();
    assert!(!blocked.status.success());
    let stderr = String::from_utf8_lossy(&blocked.stderr);
    assert!(stderr.contains("Another Tup build is active"), "{stderr}");
    assert_eq!(fs::read_to_string(&log).unwrap(), "previous build");
    assert_eq!(conn.fetch_io(42).unwrap(), [("stale.obj".to_owned(), 2)]);

    lock.unlock().unwrap();
    let workspace_lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(fixture.0.join(".tup/workspace_lock"))
        .unwrap();
    workspace_lock.lock().unwrap();
    let mut waiting = tuporc()
        .args(["build", "--log-file", "build.log", "new-target"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            waiting.try_wait().unwrap().is_none(),
            "Build exited while the monitor owned the workspace lock"
        );
        match lock.try_lock() {
            Ok(()) => lock.unlock().unwrap(),
            Err(fs::TryLockError::WouldBlock) => break,
            Err(error) => panic!("Could not check build lock: {error}"),
        }
        assert!(Instant::now() < deadline, "Build lock was never acquired");
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(conn.fetch_io(42).unwrap(), [("stale.obj".to_owned(), 2)]);

    // Give a build that ignores the workspace lock time to reach the database.
    thread::sleep(Duration::from_millis(750));
    assert_eq!(conn.fetch_io(42).unwrap(), [("stale.obj".to_owned(), 2)]);
    fs::create_dir(fixture.0.join("new-target")).unwrap();
    workspace_lock.unlock().unwrap();
    let output = waiting.wait_with_output().unwrap();
    assert!(String::from_utf8_lossy(&output.stdout).contains("Nothing to do"));
    assert_success(output);
    let contents = fs::read_to_string(&log).unwrap();
    assert!(contents.contains("Updating db new-target"));
    assert!(contents.contains("Nothing to do"));
    assert!(contents.contains("Done"));
    assert!(!contents.contains('\x1b'));

    let missing = tuporc()
        .args(["build", "--log-file", "build.log", "missing-target"])
        .output()
        .unwrap();
    assert!(!missing.status.success());
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert!(
        stderr.contains("Target not found: missing-target"),
        "{stderr}"
    );
    assert!(
        !stderr.lines().any(|line| line.trim() == "Location:"),
        "{stderr}"
    );
    let contents = fs::read_to_string(&log).unwrap();
    assert!(contents.contains("Target not found: missing-target"));
    assert!(
        !contents.lines().any(|line| line.trim() == "Location:"),
        "{contents}"
    );
    assert!(!contents.contains("Updating db new-target"));

    conn.insert_trace("current.obj", 42, 0, 2, 0).unwrap();
    assert_eq!(conn.fetch_io(42).unwrap(), [("current.obj".to_owned(), 2)]);
}

#[test]
fn resetting_legacy_trace_storage_supports_64_bit_ids() {
    let pool = TupConnectionPool::new(":memory:", 1);
    let conn = pool.get().unwrap();
    conn.execute_batch(
        "CREATE TABLE DynIO (path TEXT, pid INTEGER, gen INTEGER, typ INTEGER, childcnt INTEGER);
         CREATE INDEX DynIOIDX ON DynIO(pid);
         INSERT INTO DynIO VALUES ('old.txt', 42, 1, 0, 0);",
    )
    .unwrap();

    conn.reset_dynamic_io().unwrap();
    assert!(conn.fetch_io(42).unwrap().is_empty());

    let large_id = 1_i64 << 32;
    conn.execute(
        "INSERT INTO DynIOPath(id, path) VALUES (?1, 'readme')",
        [large_id],
    )
    .unwrap();
    conn.insert_trace("readme", 42, 2, 0, 0).unwrap();
    conn.execute("UPDATE DynIO SET rowid = ?1", [large_id])
        .unwrap();
    conn.insert_trace("readme", 42, 2, 1, 0).unwrap();

    let events = conn.fetch_io_with_path_ids(42, Some(2)).unwrap();
    assert_eq!(events.len(), 2);
    assert!(events
        .iter()
        .all(|event| event.path_id == large_id && event.path == "readme"));
    let largest_rowid: i64 = conn
        .query_row("SELECT MAX(rowid) FROM DynIO", [], |row| row.get(0))
        .unwrap();
    assert_eq!(largest_rowid, large_id + 1);

    conn.reset_dynamic_io().unwrap();
    assert!(conn.fetch_io(42).unwrap().is_empty());
    let paths: i64 = conn
        .query_row("SELECT COUNT(*) FROM DynIOPath", [], |row| row.get(0))
        .unwrap();
    assert_eq!(paths, 0);
}
