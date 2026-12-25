use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tupdb::db::{RowType, TupConnectionPool};
use tupdb::deletes::LibSqlDeletes;
use tupdb::queries::LibSqlQueries;

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let root = std::env::temp_dir().join(format!(
            "tuporc-monitor-{}-{}",
            std::process::id(),
            now.as_nanos()
        ));
        fs::create_dir(&root).unwrap();
        let workspace = Self(root);
        workspace.run(&workspace.0, &["init"]);
        workspace
    }

    fn run(&self, cwd: &Path, args: &[&str]) -> Output {
        let output = Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .current_dir(cwd)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn status(&self) -> String {
        String::from_utf8(self.run(&self.0, &["monitor", "status"]).stdout).unwrap()
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .current_dir(&self.0)
            .args(["monitor", "stop"])
            .output();
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "Monitor did not reach the expected state"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn background_monitor_updates_workspace_and_stops_through_the_main_database() {
    let workspace = Workspace::new();
    let other = Workspace::new();
    assert!(workspace.status().contains("monitor is stopped"));
    let child_dir = workspace.0.join("nested");
    fs::create_dir(&child_dir).unwrap();

    workspace.run(&child_dir, &["monitor", "start"]);
    wait_for(|| workspace.status().contains("monitor is running"));
    workspace.run(&workspace.0, &["monitor", "start"]);
    assert!(other.status().contains("monitor is stopped"));

    let file = child_dir.join("watched.txt");
    let db = workspace.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let has_file = |name: &str| {
        pool.get()
            .unwrap()
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM LiveNode WHERE name = ?)",
                [name],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false)
    };
    let producer = {
        let lock = OpenOptions::new()
            .write(true)
            .open(workspace.0.join(".tup/workspace_lock"))
            .unwrap();
        lock.lock().unwrap();
        let conn = pool.get().unwrap();
        conn.execute(
            "INSERT INTO Node (dir, type, name, srcid) VALUES (1, ?, 'test producer', NULL)",
            [RowType::Rule as u8],
        )
        .unwrap();
        let producer = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO Node (dir, type, name, srcid) VALUES (1, ?, 'generated.o', ?)",
            (RowType::GenF as u8, producer),
        )
        .unwrap();
        fs::write(workspace.0.join("generated.o"), "object").unwrap();
        fs::write(&file, "first").unwrap();
        producer
    };
    wait_for(|| has_file("watched.txt"));
    let actual_producer: i64 = pool
        .get()
        .unwrap()
        .query_row(
            "SELECT srcid FROM LiveNode WHERE name = 'generated.o'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(actual_producer, producer);
    fs::rename(&file, child_dir.join("renamed.txt")).unwrap();
    wait_for(|| has_file("renamed.txt") && !has_file("watched.txt"));
    fs::remove_file(child_dir.join("renamed.txt")).unwrap();
    wait_for(|| !has_file("renamed.txt"));

    other.run(&other.0, &["monitor", "stop"]);
    assert!(workspace.status().contains("monitor is running"));
    workspace.run(&child_dir, &["monitor", "--stop"]);
    assert!(workspace.status().contains("monitor is stopped"));
    workspace.run(&workspace.0, &["monitor", "start"]);
    wait_for(|| workspace.status().contains("monitor is running"));
    workspace.run(&workspace.0, &["monitor", "stop"]);
    assert!(workspace.status().contains("monitor is stopped"));
}

#[test]
fn monitored_header_schedules_compile_and_link_without_reparsing() {
    let workspace = Workspace::new();
    let root = &workspace.0;
    let header = root.join("input.h");
    fs::write(&header, "original").unwrap();
    fs::write(root.join("out.o"), "object").unwrap();
    fs::write(root.join("out.lib"), "library").unwrap();
    fs::write(
        root.join("Tupfile"),
        ": input.h |> echo compile > %o |> out.o
\
         : out.o |> echo link > %o |> out.lib
",
    )
    .unwrap();
    workspace.run(root, &["parse"]);
    workspace.run(root, &["monitor", "start"]);
    wait_for(|| workspace.status().contains("monitor is running"));

    let db = root.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    for rule in conn.fetch_rules_to_run().unwrap() {
        conn.unmark_modified(rule.get_id()).unwrap();
    }
    fs::write(&header, "changed header").unwrap();
    workspace.run(root, &["parse"]);
    let rules = conn.fetch_rules_to_run().unwrap();
    let mut commands = rules.iter().map(|rule| rule.get_name()).collect::<Vec<_>>();
    commands.sort_unstable();
    assert_eq!(commands, ["echo compile > out.o", "echo link > out.lib"]);
}

#[test]
fn update_skips_the_scan_with_a_running_monitor() {
    let workspace = Workspace::new();
    let root = &workspace.0;

    let output = workspace.run(root, &["build", "--timings"]);
    let timing = String::from_utf8_lossy(&output.stdout);
    assert!(timing.contains("Build timings: scan "), "{timing}");
    assert!(!timing.contains("scan skipped"), "{timing}");

    workspace.run(root, &["monitor", "start"]);
    wait_for(|| workspace.status().contains("monitor is running"));
    #[cfg(windows)]
    assert!(fs::read_dir(root.join(".tup/monitor-bin"))
        .unwrap()
        .any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("tuporc-monitor-")));

    let output = workspace.run(root, &["build", "--timings"]);
    let timing = String::from_utf8_lossy(&output.stdout);
    assert!(timing.contains("scan skipped (monitor sync"), "{timing}");
}

#[test]
fn reinit_requires_an_idle_workspace_and_keeps_outputs_with_g() {
    let workspace = Workspace::new();
    let root = &workspace.0;
    let generated = root.join("generated.o");
    fs::write(&generated, "prebuilt").unwrap();
    fs::write(root.join("input.txt"), "source").unwrap();
    fs::write(
        root.join("Tupfile"),
        ": input.txt |> echo build > %o |> generated.o\n",
    )
    .unwrap();
    workspace.run(root, &["parse"]);
    let assert_blocked = |message: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .current_dir(root)
            .arg("re-init")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains(message),
            "{stderr}"
        );
        assert_eq!(fs::read_to_string(&generated).unwrap(), "prebuilt");
        assert!(root.join(".tup/db").is_file());
    };
    {
        let build_lock = OpenOptions::new()
            .write(true)
            .open(root.join(".tup/build_lock"))
            .unwrap();
        build_lock.lock().unwrap();
        assert_blocked("Another Tup build is active");
    }
    workspace.run(root, &["monitor", "start"]);
    assert_blocked("workspace monitor is active");
    workspace.run(root, &["monitor", "stop"]);

    workspace.run(root, &["re-init", "-g"]);
    assert_eq!(fs::read_to_string(generated).unwrap(), "prebuilt");
    let db = root.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let nodes: i64 = pool
        .get()
        .unwrap()
        .query_row("SELECT count(*) FROM Node", [], |row| row.get(0))
        .unwrap();
    assert_eq!(nodes, 0);
}
