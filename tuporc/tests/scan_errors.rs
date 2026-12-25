use std::{fs, process::Command};
use tupdb::db::TupConnectionPool;
use tupdb::queries::LibSqlQueries;

#[test]
fn failed_scan_reports_path_and_preserves_index_until_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let run = |action| {
        Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .current_dir(root)
            .arg(action)
            .output()
            .unwrap()
    };
    assert!(run("init").status.success());
    let input = root.join("previous.lib");
    fs::write(&input, "input").unwrap();
    assert!(run("scan").status.success());
    let indexed = || {
        let db = root.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        conn.fetch_node_by_dir_and_name(1, "previous.lib").is_ok()
    };
    assert!(indexed());
    fs::remove_file(input).unwrap();
    let blocked = root.join("tup.config");
    #[cfg(windows)]
    let lock = {
        use std::os::windows::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .share_mode(0)
            .open(&blocked)
            .unwrap()
    };
    #[cfg(not(windows))]
    fs::create_dir(&blocked).unwrap();
    let output = run("scan");
    assert!(!output.status.success());
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(
        message.contains("tup.config") && message.contains("os error"),
        "{message}"
    );
    assert!(indexed());
    #[cfg(windows)]
    drop(lock);
    #[cfg(not(windows))]
    fs::remove_dir(blocked).unwrap();
    assert!(run("scan").status.success());
    assert!(!indexed());
}
