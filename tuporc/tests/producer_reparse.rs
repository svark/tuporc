use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};
use tupdb::db::TupConnectionPool;
use tupdb::deletes::LibSqlDeletes;
use tupdb::queries::LibSqlQueries;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn tuporc(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tuporc"))
        .args(args)
        .current_dir(root)
        .output()
        .unwrap()
}

fn assert_success(output: Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn reparse_replaces_obsolete_producer_but_rejects_second_owner() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-producer-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    let tupfile = root.0.join("Tupfile");
    let previous = ": input.txt |> echo original > %o |> out.lib\n";
    let current = ": input.txt |> echo replacement-command > %o |> out.lib\n";
    fs::write(root.0.join("input.txt"), "source").unwrap();
    fs::write(root.0.join("out.lib"), "existing archive").unwrap();
    fs::write(&tupfile, previous).unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    fs::write(&tupfile, current).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));

    let other = root.0.join("other");
    fs::create_dir(&other).unwrap();
    fs::write(other.join("input.txt"), "other source").unwrap();
    fs::write(
        other.join("Tupfile"),
        ": input.txt |> echo second > %o |> ../out.lib\n",
    )
    .unwrap();
    let conflict = tuporc(&root.0, &["parse", "other"]);
    assert!(!conflict.status.success());
    let diagnostic = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        diagnostic.contains("already has a producer"),
        "{diagnostic}"
    );

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./out.lib").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let mut rules = Vec::new();
    conn.fetch_rules_by_dirid_cb(out.get_dir(), |id| {
        rules.push(id);
        Ok(())
    })
    .unwrap();
    assert_eq!(rules, [producer]);
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert!(rule.get_name().contains("replacement-command"));
    let mut producers = Vec::new();
    conn.for_each_link(|source, target| {
        if i64::from(target) == out.get_id() {
            producers.push(i64::from(source));
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(producers, [producer]);
}

#[test]
fn missing_output_schedules_producer_and_consumers_without_reparsing() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-missing-output-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(
        root.0.join("Tupfile"),
        ": input.txt |> echo compile > %o |> build.o\n\
         : build.o |> echo link > %o |> linked.dll\n\
         : linked.dll |> echo package > %o |> packaged.dll\n\
         : input.txt |> echo unrelated > %o |> unrelated.txt\n",
    )
    .unwrap();
    fs::write(root.0.join("tup.config"), "").unwrap();
    for path in ["input.txt", "build.o", "linked.dll", "packaged.dll", "unrelated.txt"] {
        fs::write(root.0.join(path), path).unwrap();
    }
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    for rule in conn.fetch_rules_to_run().unwrap() {
        conn.unmark_modified(rule.get_id()).unwrap();
    }
    assert!(conn.fetch_rules_to_run().unwrap().is_empty());
    let object = conn.fetch_node_by_path("./build.o").unwrap();

    fs::remove_file(root.0.join("build.o")).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));

    assert_eq!(
        conn.fetch_node_by_path("./build.o").unwrap().get_id(),
        object.get_id()
    );
    let rules = conn.fetch_rules_to_run().unwrap();
    let mut names = rules.iter().map(|rule| rule.get_name()).collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "echo compile > build.o",
            "echo link > linked.dll",
            "echo package > packaged.dll"
        ]
    );
}
