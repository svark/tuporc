use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};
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

    let update = || {
        let mut command = tuporc();
        if cfg!(windows) {
            command.arg("--elevated");
        }
        command.arg("upd").output().unwrap()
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
    assert_eq!(conn.fetch_io(42).unwrap(), [("stale.obj".to_owned(), 2)]);

    drop(lock);
    assert_success(update());

    conn.insert_trace("current.obj", 42, 0, 2, 0).unwrap();
    assert_eq!(conn.fetch_io(42).unwrap(), [("current.obj".to_owned(), 2)]);
}
