use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tupdb::db::{MiscStatements, TupConnectionPool};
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
fn imported_environment_values_are_available_during_parse() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-import-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(root.0.join("input.txt"), "source").unwrap();
    fs::write(
        root.0.join("tup.config"),
        "import TUP_TEST_IMPORT_VALUE=fallback\n",
    )
    .unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "import TUP_TEST_ABSENT=from_default\n: input.txt |> echo $(TUP_TEST_IMPORT_VALUE) $(TUP_TEST_ABSENT) > %o |> bin/layout/out.txt\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    let output = Command::new(env!("CARGO_BIN_EXE_tuporc"))
        .arg("parse")
        .current_dir(&root.0)
        .env("TUP_TEST_IMPORT_VALUE", "from_env")
        .env_remove("TUP_TEST_ABSENT")
        .output()
        .unwrap();
    assert_success(output);

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./bin/layout/out.txt").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert_eq!(rule.get_name(), "echo from_env from_default > bin/layout/out.txt");
    let display: String = conn
        .query_row("SELECT display_str FROM LiveNode WHERE id = ?1", [producer], |row| row.get(0))
        .unwrap();
    assert_eq!(display, "out.txt");
    let mut outputs = Vec::new();
    conn.for_each_rule_output(producer, |output| {
        outputs.push(output.get_name().to_owned());
        Ok(())
    }).unwrap();
    assert_eq!(outputs, ["./bin/layout/out.txt"]);
    fs::remove_dir(root.0.join("bin/layout")).unwrap();
    fs::remove_dir(root.0.join("bin")).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    let mut outputs = Vec::new();
    conn.for_each_rule_output(producer, |output| {
        outputs.push(output.get_name().to_owned());
        Ok(())
    }).unwrap();
    assert_eq!(outputs, ["./bin/layout/out.txt"]);
    for path in ["Tupfile", "input.txt"] {
        let node = conn.fetch_node_by_path(format!("./{path}")).unwrap();
        let actual = fs::metadata(root.0.join(path))
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .subsec_nanos() as i64;
        assert_eq!(node.get_mtime(), actual);
    }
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
fn empty_foreach_does_not_expand_a_later_compile_command() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-empty-foreach-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(root.0.join("widget.cxx"), "source").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "CXX_DEFINES = -DBASE\n\
         CXX_COMMAND = echo $(CXX_DEFINES) %f\n\
         OCXX_SOURCES := $(wildcard *.mm)\n\
         : foreach $(OCXX_SOURCES) |> $(CXX_COMMAND) |> %B.o\n\
         CXX_DEFINES += -DEXPORT\n\
         : widget.cxx |> $(CXX_COMMAND) |> widget.o\n",
    ).unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let output = conn.fetch_node_by_path("./widget.o").unwrap();
    let producer = conn.fetch_parent_rule(output.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert_eq!(rule.get_name(), "echo -DBASE -DEXPORT widget.cxx");
}

#[test]
fn reparse_drops_an_output_removed_from_an_unchanged_command() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-removed-output-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    let tupfile = root.0.join("Tupfile");
    fs::write(root.0.join("input.txt"), "source").unwrap();
    fs::write(&tupfile, ": input.txt |> echo command |> keep.txt old.txt\n").unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let keep = conn.fetch_node_by_path("./keep.txt").unwrap().get_id();
    let producer = conn.fetch_parent_rule(keep).unwrap();
    assert!(conn.fetch_node_by_path("./old.txt").is_ok());

    fs::write(&tupfile, ": input.txt |> echo command |> keep.txt\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));

    assert_eq!(conn.fetch_parent_rule(keep).unwrap(), producer);
    let mut outputs = Vec::new();
    conn.for_each_rule_output(producer, |output| {
        outputs.push(output.get_name().to_owned());
        Ok(())
    }).unwrap();
    assert_eq!(outputs, ["./keep.txt"]);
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
    for path in [
        "input.txt",
        "build.o",
        "linked.dll",
        "packaged.dll",
        "unrelated.txt",
    ] {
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

fn sibling_workspace() -> Fixture {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-sibling-producer-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("app")).unwrap();
    fs::create_dir(root.0.join("lib")).unwrap();
    fs::write(root.0.join("lib/input.txt"), "source").unwrap();
    fs::write(root.0.join("lib/lib.o"), "prebuilt archive").unwrap();
    fs::write(root.0.join("app/app.o"), "prebuilt app").unwrap();
    fs::write(
        root.0.join("lib/Tupfile"),
        ": input.txt |> echo old-library > %o |> lib.o\n",
    )
    .unwrap();
    fs::write(
        root.0.join("app/Tupfile"),
        ": ../lib/lib.o |> echo link-app > %o |> app.o\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    root
}

#[test]
fn fresh_targeted_update_parses_a_sibling_library_producer() {
    let root = sibling_workspace();
    fs::remove_file(root.0.join("lib/lib.o")).unwrap();
    fs::write(
        root.0.join("lib/Tupfile"),
        ": input.txt |> echo old-library > %o |> lib.o ../<sibling_libs>\n",
    )
    .unwrap();
    fs::write(
        root.0.join("app/Tupfile"),
        ": ../<sibling_libs> |> echo link-app > %o |> app.o\n",
    )
    .unwrap();
    // The missing second target stops execution after parsing without starting tracing.
    let update = tuporc(&root.0, &["upd", "app", "missing-target"]);
    let stderr = String::from_utf8_lossy(&update.stderr);
    assert!(
        !update.status.success() && stderr.contains("Target not found: missing-target"),
        "{stderr}"
    );

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let producer_to_consumer: bool = conn
        .query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM LiveNormalLink output
                 JOIN Node producer ON producer.id = output.from_id
                 JOIN Node artifact ON artifact.id = output.to_id
                 JOIN LiveNormalLink member ON member.from_id = artifact.id
                 JOIN LiveNormalLink input ON input.from_id = member.to_id
                 JOIN Node consumer ON consumer.id = input.to_id
                 WHERE producer.name = 'echo old-library > lib.o'
                   AND artifact.name = 'lib.o'
                   AND consumer.name LIKE 'echo link-app %'
             )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        producer_to_consumer,
        "app is missing its sibling library's producer"
    );
}

#[test]
fn scoped_parse_keeps_sibling_tupfile_dirty_until_reparsed() {
    let root = sibling_workspace();
    assert_success(tuporc(&root.0, &["parse"]));
    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    conn.execute_batch(
        "ALTER TABLE NormalLink DROP COLUMN last_seen_parse;
         DROP TABLE ParseGeneration;
         CREATE TABLE LinkPresentList (from_id INTEGER, to_id INTEGER, srcid INTEGER);",
    )
    .unwrap();
    for (file, rule) in [
        (
            "lib/Tupfile",
            ": input.txt |> echo new-library > %o |> lib.o\n",
        ),
        (
            "app/Tupfile",
            ": ../lib/lib.o |> echo relink-app > %o |> app.o\n",
        ),
    ] {
        let path = root.0.join(file);
        let previous = fs::metadata(&path).unwrap().modified().unwrap();
        fs::write(&path, rule).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(previous + Duration::from_millis(250)))
            .unwrap();
    }
    let output = tuporc(&root.0, &["parse", "app"]);
    let progress = String::from_utf8_lossy(&output.stdout).replace('\\', "/");
    assert_success(output);
    assert_eq!(
        progress
            .lines()
            .filter(|line| line.starts_with("Parsing ") && line.ends_with("app/Tupfile"))
            .count(),
        1,
        "{progress}"
    );
    assert!(!progress.contains('\x1b'), "{progress}");
    assert!(!progress.contains("Starting.."), "{progress}");

    let lib_tupfile = conn.fetch_node_by_path("./lib/Tupfile").unwrap();
    let link_generation_range = |tup_id| {
        conn.query_row(
            "SELECT MIN(last_seen_parse), MAX(last_seen_parse) FROM NormalLink WHERE srcid = ?",
            [tup_id],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let app_tupfile = conn.fetch_node_by_path("./app/Tupfile").unwrap();
    assert_eq!(link_generation_range(app_tupfile.get_id()), (1, 1));
    assert_eq!(link_generation_range(lib_tupfile.get_id()), (0, 0));
    assert!(!conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'LinkPresentList')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap());
    let is_dirty = || {
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM ModifyList WHERE id = ?)",
            [lib_tupfile.get_id()],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(
        is_dirty(),
        "scoped parsing cleared the sibling's dirty marker"
    );

    assert_success(tuporc(&root.0, &["parse", "--skip-scan"]));
    let library = conn.fetch_node_by_path("./lib/lib.o").unwrap();
    let producer = conn.fetch_parent_rule(library.get_id()).unwrap();
    assert_eq!(
        conn.fetch_node_by_id(producer).unwrap().unwrap().get_name(),
        "echo new-library > lib.o"
    );
    assert!(!is_dirty());
    assert_eq!(link_generation_range(app_tupfile.get_id()), (1, 1));
    assert_eq!(link_generation_range(lib_tupfile.get_id()), (2, 2));
}


#[test]
fn parser_panic_preserves_the_previous_graph() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-parse-rollback-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("broken")).unwrap();
    let good = root.0.join("Tupfile");
    fs::write(root.0.join("out.txt"), "existing output").unwrap();
    fs::write(root.0.join("input.txt"), "input").unwrap();
    let broken = root.0.join("broken/Tupfile");
    fs::write(&good, ": input.txt |> echo original > %o |> out.txt\n").unwrap();
    fs::write(&broken, "# Initially valid\n").unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    fs::write(&good, ": input.txt |> echo replacement > %o |> out.txt\n").unwrap();
    fs::write(&broken, "INVALID := $(wildcard /outside-workspace/*.cpp)\n").unwrap();
    let result = tuporc(&root.0, &["parse"]);
    assert!(!result.status.success());
    let diagnostic = String::from_utf8_lossy(&result.stderr);
    assert!(diagnostic.contains("Tupfile parser panicked"), "{diagnostic}");

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./out.txt").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert!(rule.get_name().contains("original"));
    let (_, status, _) = conn.get_run_status().unwrap().unwrap();
    assert_eq!(status, "failed");
    drop(conn);
    drop(pool);

    fs::write(&broken, "include missing.tup\n").unwrap();
    let result = tuporc(&root.0, &["parse", "-k"]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("broken/Tupfile"));

    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./out.txt").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert!(rule.get_name().contains("replacement"));
    let mut dirty_tupfiles = Vec::new();
    conn.for_each_modified_tupfile(|tupfile| {
        dirty_tupfiles.push(tupfile.get_name().to_owned());
        Ok(())
    })
    .unwrap();
    assert_eq!(dirty_tupfiles, ["./broken/Tupfile"]);
    drop(conn);
    drop(pool);

    fs::write(&broken, "# Fixed\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./out.txt").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert!(rule.get_name().contains("replacement"));
}

#[test]
fn lua_link_inputs_preserve_multiple_groups_and_escaped_dollars() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-lua-group-inputs-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("producer")).unwrap();
    fs::create_dir(root.0.join("consumer")).unwrap();
    fs::write(root.0.join("consumer/linked.dll"), "existing output").unwrap();
    fs::write(
        root.0.join("producer/Tupfile"),
        ": |> echo a > %o |> a.lib ../<a_lib>\n\
         : |> echo b > %o |> b.lib ../<b_lib>\n",
    )
    .unwrap();
    fs::write(
        root.0.join("consumer/Tupfile"),
        "DLIBS += $(formatpath ../<%B_lib>, ../producer/a.lib ../producer/b.lib)\n\
         include link.lua\n\
         : linked.lib |> echo %f > %o |> downstream.exe\n",
    )
    .unwrap();
    fs::write(
        root.0.join("consumer/link.lua"),
        "tup:rule({extra_inputs = DLIBS}, [[echo '$$(wildcard $(PWD)/_private/!g' > %o]], {'linked.dll', extra_outputs = {'<consumer_lib>', 'linked.lib'}, verify_output_presence = true})\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./consumer/linked.dll").unwrap();
    let linker = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(linker).unwrap().unwrap();
    assert!(rule.get_name().contains("$$(wildcard"));
    assert!(rule.get_name().ends_with("> linked.dll"));
    assert_eq!(conn.fetch_flags(linker).unwrap(), "p");
    let import_lib = conn.fetch_node_by_path("./consumer/linked.lib").unwrap();
    assert_eq!(conn.fetch_parent_rule(import_lib.get_id()).unwrap(), linker);

    let downstream = conn.fetch_node_by_path("./consumer/downstream.exe").unwrap();
    let downstream_rule = conn.fetch_parent_rule(downstream.get_id()).unwrap();
    let mut consumes_import_lib = false;
    conn.for_each_rule_input(downstream_rule, |input| {
        consumes_import_lib |= input.get_id() == import_lib.get_id();
        Ok(())
    })
    .unwrap();
    assert!(consumes_import_lib);
    let mut groups = Vec::new();
    conn.for_each_link(|source, target| {
        if i64::from(target) == linker {
            if let Some(node) = conn.fetch_node_by_id(i64::from(source))? {
                if *node.get_type() == tupdb::db::RowType::Group {
                    groups.push(node.get_name().to_owned());
                }
            }
        }
        Ok(())
    })
    .unwrap();
    groups.sort();
    assert_eq!(groups, ["a_lib", "b_lib"]);
}

#[test]
fn grep_files_tracks_recursive_candidates_without_shell_tracing() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-grep-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("headers/deep/nested")).unwrap();
    fs::write(root.0.join("headers/widget.h"), "Q_OBJECT\n").unwrap();
    fs::write(root.0.join("headers/uiDefs.h"), "Q_OBJECT\n").unwrap();
    fs::write(root.0.join("headers/deep/nested/plain.h"), "plain\n").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        concat!(
            "MOC_HDRS := $(grep-files \"Q_OBJECT\", headers/**/*.h)\n",
            "MOC_HDRS := $(filter-out uiDefs.h,$(MOC_HDRS))\n",
            ": foreach $(MOC_HDRS) |> echo %f -o %o |> moc_%B.cpp\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let outputs = || {
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        let mut statement = conn.prepare(
            "SELECT name FROM LiveNode WHERE type = 4 AND name LIKE 'moc_%' ORDER BY name",
        ).unwrap();
        statement.query_map([], |row| row.get::<_, String>(0)).unwrap()
            .collect::<Result<Vec<_>, _>>().unwrap()
    };
    assert_eq!(outputs(), ["moc_widget.cpp"]);

    fs::write(root.0.join("headers/deep/nested/plain.h"), "Q_OBJECT\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(outputs(), ["moc_plain.cpp", "moc_widget.cpp"]);

    fs::create_dir_all(root.0.join("headers/new/deeper/leaf")).unwrap();
    fs::write(root.0.join("headers/new/deeper/leaf/added.h"), "Q_OBJECT\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(outputs(), ["moc_added.cpp", "moc_plain.cpp", "moc_widget.cpp"]);
}

#[test]
fn dollar_references_preserve_whitespace_in_variable_names() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-variable-space-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(root.0.join("input.c"), "").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        concat!(
            "MDI_INCDIR := mdi/include\n",
            "CHECK := plain=[$(MDI_INCDIR)] trailing=[$(MDI_INCDIR )] bracket=[${ MDI_INCDIR\t}] leading=[$( MDI_INCDIR)] function=[$(strip  a   b )]\n",
            ": input.c |> echo $(CHECK) %f > %o |> output.o\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let output = conn.fetch_node_by_path("./output.o").unwrap();
    let producer = conn.fetch_parent_rule(output.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert_eq!(
        rule.get_name(),
        "echo plain=[mdi/include] trailing=[] bracket=[] leading=[] function=[a b] input.c > output.o"
    );
}
