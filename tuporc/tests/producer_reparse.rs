use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tupdb::db::{MiscStatements, TupConnectionPool};
use tupdb::deletes::LibSqlDeletes;
use tupdb::inserts::LibSqlInserts;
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

fn task_marker(dir: &Path) -> String {
    let bytes = fs::read(dir.join("marker.txt")).unwrap();
    // Windows PowerShell redirects echo as UTF-16LE, sh and pwsh use UTF-8.
    let text = if let Some(data) = bytes.strip_prefix(&[0xff, 0xfe]) {
        String::from_utf16(
            &data
                .chunks_exact(2)
                .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    } else {
        String::from_utf8(bytes).unwrap()
    };
    text.replace("\r\n", "\n")
}

#[test]
fn named_tasks_run_once_per_invocation_in_prerequisite_order() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("input.txt"), "source").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            ": input.txt |> echo unrelated > %o |> unrelated.txt\n",
            "definetask greet: &task{before} input.txt\n",
            "  echo $(MSG) >> marker.txt\n  echo done >> marker.txt\nendtask\n",
            "definetask before:\n  echo before >> marker.txt\nendtask\n",
            "define self_reference\n  $(self_reference)\nendef\n",
            "definetask unused:\n  $(self_reference)\n  echo unused >> marker.txt\nendtask\n",
            "MSG := hello\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(dir, &["init"]));
    for count in 1..=2 {
        assert_success(tuporc(dir, &["build", "&task{greet}", "&task{greet}"]));
        assert_eq!(task_marker(dir), "before\nhello\ndone\n".repeat(count));
        assert!(!dir.join("unrelated.txt").exists());
    }
}

#[test]
fn named_tasks_are_opt_in_and_scoped_to_the_owning_tupfile() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("app");
    fs::create_dir(&dir).unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "include tasks.tup\n",
            "definetask greet:\n  echo second >> marker.txt\nendtask\n",
        ),
    )
    .unwrap();
    fs::write(
        dir.join("tasks.tup"),
        "definetask greet:\n  echo first >> marker.txt\nendtask\n",
    )
    .unwrap();
    assert_success(tuporc(root.path(), &["init"]));
    assert_success(tuporc(root.path(), &["build", "."]));
    assert!(!dir.join("marker.txt").exists());
    assert_success(tuporc(root.path(), &["build", "app/&task{greet}"]));
    assert_success(tuporc(&dir, &["build", "&task{greet}"]));
    assert_success(tuporc(root.path(), &["build"]));
    assert_eq!(task_marker(&dir), "first\nsecond\nfirst\nsecond\n");
    assert!(!root.path().join("marker.txt").exists());
}

#[test]
fn named_task_resolves_generated_inputs_and_respects_the_install_phase() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("input.txt"), "source").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "install : input.txt |> cp %f %o |> staged.txt\n",
            "definetask check: staged.txt\n  echo ran > marker.txt\nendtask\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(dir, &["init"]));
    let output = tuporc(dir, &["build", "&task{check}"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && stderr.contains("depends on install output staged.txt"),
        "{stderr}"
    );
    assert!(!dir.join("marker.txt").exists());
}

#[test]
fn named_task_errors_prevent_dependent_commands() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "definetask a: &task{b}\n  echo a >> marker.txt\nendtask\n",
            "definetask b: &task{a}\n  echo b >> marker.txt\nendtask\n",
            "definetask bad:\n  exit 7\n  echo bad >> marker.txt\nendtask\n",
            "definetask dependent: &task{bad}\n  echo dependent >> marker.txt\nendtask\n",
            "definetask missing: &task{unknown}\n  echo missing >> marker.txt\nendtask\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(dir, &["init"]));
    for (name, expected) in [
        ("a", "cycle"),
        ("missing", "unknown"),
        ("unknown", "unknown"),
        ("dependent", "bad"),
    ] {
        let result = tuporc(dir, &["build", &format!("&task{{{name}}}")]);
        assert!(!result.status.success(), "{name}");
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert!(!dir.join("marker.txt").exists());
    }
}

#[test]
fn print_task_expands_only_the_requested_recipes_without_running_them() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("app");
    fs::create_dir(&dir).unwrap();
    fs::write(root.path().join("Tupfile.ini"), "").unwrap();
    fs::write(root.path().join("tup.config"), "MSG = hello\n").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "OUT := marker\n",
            "definetask before:\n  echo before\nendtask\n",
            "definetask greet: &task{before}\n",
            "  echo $(MSG) > $(OUT)\n  echo done\nendtask\n",
            "definetask other:\n  echo other\nendtask\n",
        ),
    )
    .unwrap();

    let output = tuporc(&dir, &["print-task", "greet"]);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "echo hello > marker\necho done\n"
    );
    assert_success(output);
    assert!(!dir.join("marker").exists());

    let output = tuporc(
        root.path(),
        &["print-task", "-f", "app/Tupfile", "other", "before"],
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "echo other\necho before\n"
    );
    assert_success(output);

    let output = tuporc(&dir, &["print-task", "greet", "missing"]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing"));
}

#[test]
fn print_task_selects_recipe_branches_and_expands_calls() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("app");
    fs::create_dir(&dir).unwrap();
    fs::write(root.path().join("Tupfile.ini"), "").unwrap();
    fs::write(
        root.path().join("tup.config"),
        "PLATFORM = win\nHW_DEBUG = 0\n",
    )
    .unwrap();
    fs::create_dir(dir.join("lib")).unwrap();
    fs::write(dir.join("lib/a.dll"), "").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "CP := cp\nDEST = bin\n",
            "define files\n  $(wildcard $1/**/$2)\nendef\n",
            "define copy\n  $(CP) $(1) $(DEST)\n  echo $(PLATFORM)\nendef\n",
            "definetask install:\n",
            "  ifneq ($(PLATFORM),win)\n    echo unix\n",
            "  else ifeq ($(HW_DEBUG),0)\n",
            "    ifdef CP\n      $(call copy,release.dll)\n    endif\n",
            "    echo $(notdir $(TUP_DOT)) \"$(call files,.,*.dll)\"\n",
            "  else\n    echo debug\n  endif\n",
            "  ifeq ($(PLATFORM),win)\n    echo windows\n  else\n    echo linux\n  endif\nendtask\n",
            "definetask empty:\n  ifeq ($(HW_DEBUG),1)\n    echo debug\n  endif\nendtask\n",
        ),
    )
    .unwrap();
    let output = tuporc(&dir, &["print-task", "install", "empty"]);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).replace('\\', "/"),
        "cp release.dll bin\necho win\necho app \"lib/a.dll\"\necho windows\n"
    );
    assert_success(output);

    fs::remove_file(dir.join("lib/a.dll")).unwrap();
    let output = tuporc(&dir, &["print-task", "--json", "install"]);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_success(output);
    assert_eq!(report["recipe"][2], "echo app \"\"");
    assert_eq!(
        report["input_recipe"],
        serde_json::json!([
            "cp release.dll bin",
            "echo win",
            "echo app \"$(wildcard ./**/*.dll)\"",
            "echo windows"
        ])
    );
    let raw = tuporc(&dir, &["print-task", "--raw", "install"]);
    let text = String::from_utf8_lossy(&raw.stdout);
    assert!(text.contains("  ifneq ($(PLATFORM),win)\n    echo unix\n"));
    assert!(text.contains("      $(call copy,release.dll)\n"));
    assert_eq!(
        report["raw_recipe"],
        serde_json::json!(text.lines().collect::<Vec<_>>())
    );
    assert_success(raw);
    assert!(!root.path().join(".tup").exists());
}

#[test]
fn print_task_keeps_all_active_definitions_in_order() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("Tupfile.ini"), "").unwrap();
    fs::write(dir.join("tup.config"), "PLATFORM = win\n").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "ifeq ($(PLATFORM),win)\n",
            "    DEST := examples\n",
            "    definetask install:\n        cp runtime.dll $(DEST)/\n    endtask\n",
            "endif\n",
            "DEST := include\n",
            "definetask install:\n    cp api.h $(DEST)/\nendtask\n",
        ),
    )
    .unwrap();

    let expanded = ["cp runtime.dll include/", "cp api.h include/"];
    let raw = ["        cp runtime.dll $(DEST)/", "    cp api.h $(DEST)/"];
    for (options, expected) in [(&[][..], expanded), (&["--raw"][..], raw)] {
        let output = tuporc(dir, &[&["print-task"], options, &["install"]].concat());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            expected.join("\n") + "\n"
        );
        assert_success(output);
    }
    let output = tuporc(dir, &["print-task", "--json", "install"]);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["recipe"], serde_json::json!(expanded));
    assert_eq!(report["input_recipe"], serde_json::json!(expanded));
    assert_eq!(report["raw_recipe"], serde_json::json!(raw));
    assert_success(output);

    fs::write(dir.join("tup.config"), "PLATFORM = linux\n").unwrap();
    let output = tuporc(dir, &["print-task", "install"]);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "cp api.h include/\n"
    );
    assert_success(output);
}

#[test]
fn print_task_finds_active_definitions_in_nested_includes() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("Tupfile.ini"), "").unwrap();
    fs::write(dir.join("tup.config"), "ENABLE = 1\n").unwrap();
    fs::create_dir_all(dir.join("shared/nested")).unwrap();
    fs::create_dir(dir.join("app")).unwrap();
    fs::write(
        dir.join("shared/tasks.tup"),
        concat!(
            "definetask install:\n    echo shared\nendtask\n",
            "ifeq ($(ENABLE),1)\n    include nested/tasks.tup\nendif\n",
        ),
    )
    .unwrap();
    fs::write(
        dir.join("shared/nested/tasks.tup"),
        "definetask package:\n    echo nested $(ENABLE)\nendtask\n",
    )
    .unwrap();
    fs::write(
        dir.join("app/Tupfile"),
        concat!(
            "definetask install:\n    echo before include\nendtask\n",
            "include ../shared/tasks.tup\n",
            "definetask install:\n    echo after include\nendtask\n",
        ),
    )
    .unwrap();

    let args = ["print-task", "-f", "app/Tupfile"];
    let output = tuporc(dir, &[args.as_slice(), &["install", "package"]].concat());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "echo before include\necho shared\necho after include\necho nested 1\n"
    );
    assert_success(output);

    let output = tuporc(dir, &[args.as_slice(), &["--json", "package"]].concat());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["input_recipe"], serde_json::json!(["echo nested 1"]));
    assert_eq!(
        report["raw_recipe"],
        serde_json::json!(["    echo nested $(ENABLE)"])
    );
    assert_success(output);

    fs::write(dir.join("tup.config"), "ENABLE = 0\n").unwrap();
    let output = tuporc(dir, &[args.as_slice(), &["package"]].concat());
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Task 'package' not found"));
}

#[test]
fn print_task_expands_recipes_after_assignments_and_includes() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("Tupfile.ini"), "").unwrap();
    fs::write(dir.join("tup.config"), "").unwrap();
    fs::write(
        dir.join("Tupfile"),
        concat!(
            "DEST := early\n",
            "RECURSIVE = $(DEST)\n",
            "ifeq ($(RECURSIVE),early)\n",
            "    SNAPSHOT := $(RECURSIVE)\n",
            "    definetask install:\n",
            "        ifeq ($(DEST),early)\n",
            "            $(call copy,example.dll)\n",
            "        endif\n",
            "        echo $(SNAPSHOT) $(RECURSIVE)\n",
            "    endtask\n",
            "endif\n",
            "define self_reference\n    $(self_reference)\nendef\n",
            "definetask unused:\n    $(self_reference)\nendtask\n",
            "include late.tup\n",
        ),
    )
    .unwrap();
    fs::write(
        dir.join("late.tup"),
        "DEST := late\nFLAGS := -ruf\ndefine copy\n    cp $(FLAGS) $(1) $(DEST)/\nendef\n",
    )
    .unwrap();

    let output = tuporc(dir, &["print-task", "--json", "install"]);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
    let expected = serde_json::json!(["cp -ruf example.dll late/", "echo early late"]);
    assert_eq!(report["recipe"], expected);
    assert_eq!(report["input_recipe"], expected);
    assert_success(output);
}

#[test]
fn parse_output_only_names_tupfiles_with_errors() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-parse-output-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    let native = root.0.join("native");
    let lua = root.0.join("lua");
    fs::create_dir_all(&native).unwrap();
    fs::create_dir(&lua).unwrap();
    fs::write(
        native.join("Tupfile"),
        ": |> echo native > %o |> native.out\n",
    )
    .unwrap();
    let lua_tupfile = lua.join("Tupfile.lua");
    fs::write(&lua_tupfile, "tup:rule({}, 'echo lua > %o', {'lua.out'})\n").unwrap();
    assert_success(tuporc(&root.0, &["init"]));

    let parse = || {
        Command::new(env!("CARGO_BIN_EXE_tuporc"))
            .arg("parse")
            .current_dir(&root.0)
            .env_remove("RUST_LOG")
            .output()
            .unwrap()
    };
    let output = parse();
    for stream in [&output.stdout, &output.stderr] {
        let stream = String::from_utf8_lossy(stream);
        assert!(!stream.contains("Tupfile"), "{stream}");
        assert!(
            !stream.contains("Error while looking for TupRules"),
            "{stream}"
        );
    }
    assert_success(output);

    fs::write(&lua_tupfile, "error('broken Lua rule')\n").unwrap();
    let output = parse();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Tupfile.lua"), "{stderr}");
    assert!(stderr.contains("broken Lua rule"), "{stderr}");
}

#[test]
fn import_changes_reconcile_the_expanded_graph() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("input"), "input").unwrap();
    fs::write(root.path().join("selected.out"), "default\n").unwrap();
    fs::write(root.path().join("unchanged.out"), "constant\n").unwrap();
    fs::write(
        root.path().join("tup.config"),
        "import TUP_TEST_GRAPH_ENV=default\n",
    )
    .unwrap();
    fs::write(
        root.path().join("Tupfile"),
        concat!(
            ": input |> echo $(TUP_TEST_GRAPH_ENV) > %o |> selected.out\n",
            ": input |> echo constant > %o |> unchanged.out\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(root.path(), &["init"]));
    let parse = |value: Option<&str>, unrelated: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tuporc"));
        command
            .arg("parse")
            .current_dir(root.path())
            .env("TUP_TEST_UNRELATED_ENV", unrelated);
        if let Some(value) = value {
            command.env("TUP_TEST_GRAPH_ENV", value);
        } else {
            command.env_remove("TUP_TEST_GRAPH_ENV");
        }
        assert_success(command.output().unwrap());
    };
    parse(None, "first");
    let db = root.path().join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    assert!(conn.fetch_node_by_dir_and_name(-2, "").is_err());
    for rule in conn.fetch_rules_to_run().unwrap() {
        conn.unmark_modified(rule.get_id()).unwrap();
    }
    parse(None, "second");
    assert!(conn.fetch_rules_to_run().unwrap().is_empty());

    parse(Some("new_value"), "second");
    let rules = conn.fetch_rules_to_run().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].get_name(), "echo new_value > selected.out");
    conn.unmark_modified(rules[0].get_id()).unwrap();

    parse(None, "second");
    let rules = conn.fetch_rules_to_run().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].get_name(), "echo default > selected.out");
}

#[test]
fn changed_exports_requeue_only_their_owners_rules() {
    let root = tempfile::tempdir().unwrap();
    for name in ["first", "second"] {
        let dir = root.path().join(name);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("input"), "source").unwrap();
        fs::write(dir.join("out"), "existing").unwrap();
        let value = if name == "first" { "" } else { " := local" };
        fs::write(
            dir.join("Tupfile"),
            format!(": input |> echo {name} > %o |> out\nexport TUP_TEST_RUNTIME{value}\n"),
        )
        .unwrap();
    }
    assert_success(tuporc(root.path(), &["init"]));
    let parse = |value: &str| {
        assert_success(
            Command::new(env!("CARGO_BIN_EXE_tuporc"))
                .arg("parse")
                .current_dir(root.path())
                .env("TUP_TEST_RUNTIME", value)
                .output()
                .unwrap(),
        );
    };
    parse("inherited_value");
    let db = root.path().join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let rules = conn.fetch_rules_to_run().unwrap();
    assert_eq!(rules.len(), 2);
    for rule in rules {
        let saved = conn
            .fetch_tupfile_exports(rule.get_srcid())
            .unwrap()
            .unwrap();
        assert!(!saved.contains("inherited_value"));
        assert_eq!(saved.contains("local"), rule.get_name().contains("second"));
        conn.unmark_modified(rule.get_id()).unwrap();
    }
    parse("inherited_value");
    assert!(conn.fetch_rules_to_run().unwrap().is_empty());
    parse("changed");
    let rules = conn.fetch_rules_to_run().unwrap();
    assert_eq!(rules.len(), 1);
    assert!(rules[0].get_name().contains("first"));
    conn.unmark_modified(rules[0].get_id()).unwrap();

    fs::write(
        root.path().join("second/Tupfile"),
        ": input |> echo second > %o |> out\n",
    )
    .unwrap();
    parse("changed");
    let rules = conn.fetch_rules_to_run().unwrap();
    assert_eq!(rules.len(), 1);
    assert!(rules[0].get_name().contains("second"));
}

#[test]
fn parse_commands_see_exports_while_substitution_requires_an_import() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("Tupfile.ini"), "").unwrap();
    fs::write(
        root.path().join("emit.sh"),
        "printf '%s := [%s]\\n' \"$1\" \"$TUP_TEST_PARSE_ENV\"\n",
    )
    .unwrap();
    fs::write(
        root.path().join("Tupfile"),
        concat!(
            "export TUP_TEST_PARSE_ENV\n",
            "BEFORE := [$(TUP_TEST_PARSE_ENV)]\n",
            "SHELL_BEFORE := [$(shell-noio printenv TUP_TEST_PARSE_ENV || true)]\n",
            "run sh ./emit.sh RUN_BEFORE\n",
            "import TUP_TEST_PARSE_ENV\n",
            "SHELL_AFTER := [$(shell-noio printenv TUP_TEST_PARSE_ENV || true)]\n",
            "run sh ./emit.sh RUN_AFTER\n",
            "export TUP_TEST_PARSE_ENV := local\n",
            "run sh ./emit.sh RUN_LOCAL\n",
            "unexport TUP_TEST_PARSE_ENV\n",
            "run sh ./emit.sh RUN_REMOVED\n",
            "definetask inspect :\n",
            "  echo $(BEFORE) $(SHELL_BEFORE) $(RUN_BEFORE) [$(TUP_TEST_PARSE_ENV)] $(SHELL_AFTER) $(RUN_AFTER) $(RUN_LOCAL) $(RUN_REMOVED) [$(PATH)]\n",
            "endtask\n",
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_tuporc"))
        .args(["print-task", "inspect"])
        .current_dir(root.path())
        .env("SHELL", "sh")
        .env("TUP_TEST_PARSE_ENV", "explicit")
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .replace("\r\n", "\n")
            .trim(),
        "echo [] [explicit\n] [explicit] [local] [explicit\n] [explicit] [local] [] []",
    );
    assert_success(output);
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
    let parse = || {
        assert_success(
            Command::new(env!("CARGO_BIN_EXE_tuporc"))
                .arg("parse")
                .current_dir(&root.0)
                .env("TUP_TEST_IMPORT_VALUE", "from_env")
                .env_remove("TUP_TEST_ABSENT")
                .output()
                .unwrap(),
        );
    };
    parse();

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let out = conn.fetch_node_by_path("./bin/layout/out.txt").unwrap();
    let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
    let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
    assert_eq!(
        rule.get_name(),
        "echo from_env from_default > bin/layout/out.txt"
    );
    let display: String = conn
        .query_row(
            "SELECT display_str FROM LiveNode WHERE id = ?1",
            [producer],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(display, "out.txt");
    let mut outputs = Vec::new();
    conn.for_each_rule_output(producer, |output| {
        outputs.push(output.get_name().to_owned());
        Ok(())
    })
    .unwrap();
    assert_eq!(outputs, ["./bin/layout/out.txt"]);
    fs::remove_dir(root.0.join("bin/layout")).unwrap();
    fs::remove_dir(root.0.join("bin")).unwrap();
    parse();
    let mut outputs = Vec::new();
    conn.for_each_rule_output(producer, |output| {
        outputs.push(output.get_name().to_owned());
        Ok(())
    })
    .unwrap();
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
fn install_resolves_sibling_products_on_first_parse() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-clean-install-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("lib")).unwrap();
    fs::create_dir(root.0.join("app")).unwrap();
    fs::write(root.0.join("lib/seed"), "source").unwrap();
    fs::create_dir(root.0.join("lib/mixed")).unwrap();
    fs::write(root.0.join("lib/mixed/static.dll"), "input").unwrap();
    fs::write(
        root.0.join("lib/Tupfile"),
        concat!(
            ": seed |> echo dll > %o |> bin/app.dll\n",
            ": seed |> echo mixed > %o |> mixed/built.dll\n",
        ),
    )
    .unwrap();
    fs::write(
        root.0.join("app/Tupfile"),
        concat!(
            "install : foreach ../lib/mixed/*.dll |> cp %f %o |> mixed/%b\n",
            "install : foreach exact/app.dll |> cp %f %o |> alias/renamed.dll\n",
            "install : ../lib/bin/app.dll |> cp %f %o |> exact/app.dll\n",
            "install : foreach ../lib/bin/*.dll |> cp %f %o |> glob/%b\n",
            "install : $(tree ../lib/bin) |> cp -rf ../lib/bin/. out/ |> $(tree out)\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));
    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let input = conn.fetch_node_by_path("./lib/bin/app.dll").unwrap();
    assert!(conn.fetch_parent_rule(input.get_id()).unwrap() > 0);
    for name in ["static", "built"] {
        let path = format!("./app/mixed/{name}.dll");
        assert!(conn.fetch_node_by_path(&path).is_ok(), "{path}");
    }
    let alias = conn.fetch_node_by_path("./app/alias/renamed.dll").unwrap();
    assert!(conn.fetch_parent_rule(alias.get_id()).unwrap() > 0);
    for kind in ["exact", "glob", "out"] {
        let output = conn
            .fetch_node_by_path(&format!("./app/{kind}/app.dll"))
            .unwrap();
        let owner = conn.fetch_parent_rule(output.get_id()).unwrap();
        assert_eq!(conn.fetch_flags(owner).unwrap(), "i");
        let links: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM NormalLink WHERE from_id = ?1 AND to_id = ?2",
                [input.get_id(), owner],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(links, 1, "{kind}");
    }
    fs::write(
        root.0.join("app/Tupfile"),
        "install : ../lib/missing |> cp %f %o |> bad.dll\n",
    )
    .unwrap();
    let failed = tuporc(&root.0, &["parse"]);
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("missing install input"));
}

#[test]
fn install_prefix_persists_on_expanded_rules_and_can_be_removed() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-install-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(root.0.join("source.txt"), "source").unwrap();
    let tupfile = root.0.join("Tupfile");
    let rules = concat!(
        "EXEC := app.exe\nCP := cp\nINSTALL_DIR := bin\n",
        ": source.txt |> build %f %o |> $(EXEC)\n",
        "install : $(EXEC) |> $(CP) -f %f %o |> $(INSTALL_DIR)/%b\n",
        "!copy = |> ^p Copy %f^ cp %f %o |>\n",
        "install : foreach source.txt |> !copy |> share/%b\n",
    );
    fs::write(&tupfile, rules).unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let flags = |path: &str| {
        let output = conn.fetch_node_by_path(path).unwrap();
        let owner = conn.fetch_parent_rule(output.get_id()).unwrap();
        conn.fetch_flags(owner).unwrap()
    };
    assert_eq!(flags("./app.exe"), "");
    assert_eq!(flags("./bin/app.exe"), "i");
    assert_eq!(flags("./share/source.txt"), "pi");
    let pending = conn.fetch_rules_to_run().unwrap();
    assert!(pending
        .iter()
        .any(|rule| rule.get_name() == "cp -f app.exe bin/app.exe" && rule.get_flags() == "i"));

    fs::write(&tupfile, rules.replace("install :", ":")).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(flags("./bin/app.exe"), "");
    assert_eq!(flags("./share/source.txt"), "p");
}

#[test]
fn max_parallel_groups_expanded_rules_and_refreshes_on_reparse() {
    let root = tempfile::tempdir().unwrap();
    let tupfile = root.path().join("Tupfile");
    let lua = root.path().join("rules.lua");
    for input in ["a.in", "b.in"] {
        fs::write(root.path().join(input), "input").unwrap();
    }
    let rules = concat!(
        "TUP_MAX_PARALLEL := 4\n",
        "TUP_JOB_MEMORY_MIB := 6144\n",
        "!copy = |> cp %f %o |>\n",
        ".MAXPARALLEL 1 # serial expansion\n",
        ": foreach *.in |> !copy |> %B.one\n",
        ".MAXPARALLEL 2\n",
        ": foreach *.in |> cp %f %o |> %B.two\n",
        "include rules.lua\n",
    );
    fs::write(&tupfile, rules).unwrap();
    fs::write(
        &lua,
        "for _, name in ipairs({'a', 'b'}) do\n\
         tup:rule(name .. '.in', 'cp %f %o', {name .. '.lua-out', max_parallel = 1})\n\
         end\n",
    )
    .unwrap();
    assert_success(tuporc(root.path(), &["init"]));

    let conn = rusqlite::Connection::open(root.path().join(".tup/db")).unwrap();
    // Exercise startup against a database written before scheduling limits existed.
    conn.execute_batch(
        "DROP TRIGGER RemoveRuleParallelism; DROP TABLE RuleParallelism;
         DROP TRIGGER RemoveTupfileParallelism; DROP TABLE TupfileParallelism;
         DROP TRIGGER RemoveTupfileJobMemory; DROP TABLE TupfileJobMemory;",
    )
    .unwrap();
    assert_success(tuporc(root.path(), &["parse"]));
    let groups = || {
        let mut query = conn
            .prepare(
                "SELECT max_jobs, count(*) FROM RuleParallelism
             GROUP BY group_id, max_jobs ORDER BY max_jobs, group_id",
            )
            .unwrap();
        query
            .query_map([], |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u32>(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let tupfile_limit = || {
        conn.query_row("SELECT max(max_jobs) FROM TupfileParallelism", [], |row| {
            row.get::<_, Option<u32>>(0)
        })
        .unwrap()
    };
    assert_eq!(groups(), [(1, 2), (1, 2), (2, 2)]);
    assert_eq!(tupfile_limit(), Some(4));
    let job_memory = || {
        conn.query_row("SELECT max(memory_mib) FROM TupfileJobMemory", [], |row| {
            row.get::<_, Option<u32>>(0)
        })
        .unwrap()
    };
    assert_eq!(job_memory(), Some(6144));

    fs::write(
        &tupfile,
        rules
            .replace(".MAXPARALLEL 2\n", "")
            .replace("TUP_MAX_PARALLEL := 4\n", "")
            .replace("TUP_JOB_MEMORY_MIB := 6144\n", ""),
    )
    .unwrap();
    assert_success(tuporc(root.path(), &["parse"]));
    assert_eq!(groups(), [(1, 2), (1, 2)]);
    assert_eq!(tupfile_limit(), None);
    assert_eq!(job_memory(), None);

    fs::write(&tupfile, rules.replace(".MAXPARALLEL 2", ".MAXPARALLEL 0")).unwrap();
    let failed = tuporc(root.path(), &["parse"]);
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains(".MAXPARALLEL expects a positive integer")
    );
    assert_eq!(groups(), [(1, 2), (1, 2)]);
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
    )
    .unwrap();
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
    fs::write(
        &tupfile,
        ": input.txt |> echo command |> keep.txt old.txt\n",
    )
    .unwrap();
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
    })
    .unwrap();
    assert_eq!(outputs, ["./keep.txt"]);
}

#[test]
fn removing_rules_and_tupfiles_cleans_up_outputs_and_groups() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-deleted-tupfile-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    let retired = root.0.join("retired");
    fs::create_dir_all(&retired).unwrap();
    fs::create_dir(root.0.join("survivor")).unwrap();
    let tupfile = retired.join("Tupfile");
    let remaining_rule = ": source.txt |> echo file > %o |> file.txt ../<second>\n";
    fs::write(
        &tupfile,
        format!(": source.txt |> echo line > %o |> nested/line.txt ../<first>\n{remaining_rule}"),
    )
    .unwrap();
    fs::write(
        root.0.join("survivor/Tupfile"),
        ": ../retired/source.txt |> echo first > %o |> keep-first.txt ../<first>\n\
         : ../retired/source.txt |> echo second > %o |> keep-second.txt ../<second>\n",
    )
    .unwrap();
    fs::write(retired.join("source.txt"), "source").unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    // Materialize the declared outputs without requiring a privileged trace session.
    let files = [
        "retired/nested/line.txt",
        "retired/file.txt",
        "survivor/keep-first.txt",
        "survivor/keep-second.txt",
    ];
    for path in files {
        fs::write(root.0.join(path), path).unwrap();
    }
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let ids = files.map(|path| {
        let output = conn.fetch_node_by_path(format!("./{path}")).unwrap();
        assert_eq!(*output.get_type(), tupdb::db::RowType::GenF, "{path}");
        output.get_id()
    });
    let line_rule = conn.fetch_parent_rule(ids[0]).unwrap();
    let file_rule = conn.fetch_parent_rule(ids[1]).unwrap();
    let tupfile_id = conn
        .fetch_node_by_path("./retired/Tupfile")
        .unwrap()
        .get_id();
    let group_members = |keep_id| {
        let mut stmt = conn
            .prepare(
                "SELECT member.from_id FROM NormalLink AS member
                 JOIN NormalLink AS keep ON member.to_id = keep.to_id
                 JOIN Node AS target ON target.id = keep.to_id
                 JOIN NodeType AS kind ON kind.type_index = target.type
                 WHERE keep.from_id = ?1 AND kind.type = 'Group'
                 ORDER BY member.from_id",
            )
            .unwrap();
        stmt.query_map([keep_id], |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let assert_removed = |index: usize, rule| {
        assert!(conn.fetch_node_by_id_raw(rule).unwrap().is_none());
        assert!(conn.fetch_node_by_id_raw(ids[index]).unwrap().is_none());
        assert!(!root.0.join(files[index]).try_exists().unwrap());
    };
    let mut first_members = [ids[0], ids[2]];
    let mut second_members = [ids[1], ids[3]];
    first_members.sort_unstable();
    second_members.sort_unstable();
    assert_eq!(group_members(ids[2]), first_members);
    assert_eq!(group_members(ids[3]), second_members);

    let previous = fs::metadata(&tupfile).unwrap().modified().unwrap();
    fs::write(&tupfile, remaining_rule).unwrap();
    fs::File::options()
        .write(true)
        .open(&tupfile)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(previous + Duration::from_millis(250)))
        .unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_removed(0, line_rule);
    assert_eq!(group_members(ids[2]), [ids[2]]);
    assert_eq!(group_members(ids[3]), second_members);
    assert_eq!(conn.fetch_parent_rule(ids[1]).unwrap(), file_rule);
    assert!(retired.join("file.txt").is_file());

    fs::remove_file(tupfile).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert!(conn.fetch_node_by_id_raw(tupfile_id).unwrap().is_none());
    assert_removed(1, file_rule);
    assert_eq!(group_members(ids[2]), [ids[2]]);
    assert_eq!(group_members(ids[3]), [ids[3]]);
    for path in &files[2..] {
        assert_eq!(fs::read_to_string(root.0.join(path)).unwrap(), *path);
    }
    assert_eq!(
        fs::read_to_string(retired.join("source.txt")).unwrap(),
        "source"
    );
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
    let update = tuporc(&root.0, &["build", "app", "missing-target"]);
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
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert_success(output);
    assert!(!stdout.contains("Tupfile"), "{stdout}");
    assert!(!stdout.contains('\x1b'), "{stdout}");
    assert!(!stdout.contains("Starting.."), "{stdout}");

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
    assert!(
        diagnostic.contains("Tupfile parser panicked"),
        "{diagnostic}"
    );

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
         : |> echo b > %o |> libb.lib ../<libb_lib>\n\
         : |> echo dh > %o |> libdh.a ../<dh_lib>\n\
         : |> echo mesh > %o |> libmesh.kernel.so.2.1 ../<mesh.kernel_lib>\n\
         : |> echo flag > %o |> flag.lib ../<flag_lib>\n",
    )
    .unwrap();
    fs::write(
        root.0.join("consumer/Tupfile"),
        "DLIBS += $(formatpath ../<%B_lib>, $(groupname -L../producer ../producer/a.lib ../producer/libb.lib \"../producer/libdh.a\" ../producer/libmesh.kernel.so.2.1 -lflag))\n\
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

    let downstream = conn
        .fetch_node_by_path("./consumer/downstream.exe")
        .unwrap();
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
    assert_eq!(
        groups,
        ["a_lib", "dh_lib", "flag_lib", "libb_lib", "mesh.kernel_lib"]
    );
}

#[test]
fn growing_an_installed_tree_schedules_the_existing_command() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-grow-install-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir_all(root.0.join("src")).unwrap();
    fs::create_dir(root.0.join("out")).unwrap();
    fs::write(root.0.join("src/a"), "existing").unwrap();
    fs::write(root.0.join("out/a"), "existing").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "install : $(tree src) |> cp -rf src/. out/ |> $(tree out)\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));
    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let command = conn.fetch_rules_to_run().unwrap()[0].get_id();
    conn.unmark_modified(command).unwrap();
    fs::create_dir(root.0.join("src/nested")).unwrap();
    fs::write(root.0.join("src/nested/b"), "new").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    let pending = conn.fetch_rules_to_run().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].get_id(), command);
}

#[test]
fn tree_copy_tracks_files_and_reparses_on_membership_changes() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-tree-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    let source = root.0.join("src/resources");
    fs::create_dir_all(source.join("icons")).unwrap();
    fs::write(
        root.0.join("Tupfile"),
        concat!(
            "CP := cp\nSOURCE_DIR := src\nDEST_DIR := install\n",
            ": $(tree $(SOURCE_DIR)/resources) \\\n",
            "    |> $(CP) -rf $(SOURCE_DIR)/resources $(DEST_DIR) \\\n",
            "    |> $(tree $(DEST_DIR)/resources)\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    let check = |paths: &[&str]| {
        assert_success(tuporc(&root.0, &["parse"]));
        let db = root.0.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        let out = conn.fetch_node_by_path("./install/resources/logo").unwrap();
        let dir = conn.fetch_dirid_by_path("./src/resources").unwrap();
        let glob = conn.fetch_node_by_dir_and_name(dir, "**/*").unwrap();
        let producer = conn.fetch_parent_rule(out.get_id()).unwrap();
        let rule = conn.fetch_node_by_id(producer).unwrap().unwrap();
        assert_eq!(rule.get_name(), "cp -rf src/resources install");
        let mut inputs = Vec::new();
        let mut outputs = Vec::new();
        conn.for_each_rule_input(producer, |node| {
            inputs.push(node.get_name().to_owned());
            Ok(())
        })
        .unwrap();
        conn.for_each_rule_output(producer, |node| {
            outputs.push(node.get_name().to_owned());
            Ok(())
        })
        .unwrap();
        inputs.sort();
        outputs.sort();
        let expected = |base: &str| {
            paths
                .iter()
                .map(|path| format!("./{base}/resources/{path}"))
                .collect::<Vec<_>>()
        };
        let mut expected_inputs = vec!["./Tupfile".to_owned()];
        expected_inputs.extend(expected("src"));
        assert_eq!(inputs, expected_inputs);
        assert_eq!(outputs, expected("install"));
        let hash = conn.compute_glob_sha(glob.get_id()).unwrap();
        assert_eq!(hash, conn.fetch_saved_nodesha256(glob.get_id()).unwrap());
        hash
    };
    fs::write(source.join("logo"), "top").unwrap();
    fs::write(source.join("icons/logo"), "nested").unwrap();
    let before = check(&["icons/logo", "logo"]);
    fs::create_dir_all(source.join("new/sub")).unwrap();
    fs::write(source.join("new/sub/a file.txt"), "added").unwrap();
    let after = check(&["icons/logo", "logo", "new/sub/a file.txt"]);
    assert_ne!(before, after);
    fs::remove_file(source.join("icons/logo")).unwrap();
    check(&["logo", "new/sub/a file.txt"]);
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
        let mut statement = conn
            .prepare("SELECT name FROM LiveNode WHERE type = 4 AND name LIKE 'moc_%' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(outputs(), ["moc_widget.cpp"]);

    fs::write(root.0.join("headers/deep/nested/plain.h"), "Q_OBJECT\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(outputs(), ["moc_plain.cpp", "moc_widget.cpp"]);

    fs::create_dir_all(root.0.join("headers/new/deeper/leaf")).unwrap();
    fs::write(root.0.join("headers/new/deeper/leaf/added.h"), "Q_OBJECT\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(
        outputs(),
        ["moc_added.cpp", "moc_plain.cpp", "moc_widget.cpp"]
    );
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

#[test]
fn reparse_of_link_include_preserves_successful_compile_rule() {
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-link-reparse-{}-{}",
        std::process::id(),
        timestamp.as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    fs::write(root.0.join("source.c"), "source").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        ": source.c |> echo compile > %o |> object.o\ninclude link.tup\n",
    )
    .unwrap();
    let link = root.0.join("link.tup");
    fs::write(&link, ": object.o |> echo old-link > %o |> program.exe\n").unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    assert_success(tuporc(&root.0, &["parse"]));

    fs::write(root.0.join("object.o"), "compiled").unwrap();
    fs::write(root.0.join("program.exe"), "linked").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));

    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let output = conn.fetch_node_by_path("./object.o").unwrap();
    let compile_rule = conn.fetch_parent_rule(output.get_id()).unwrap();
    conn.mark_rule_succeeded(compile_rule).unwrap();
    drop(conn);

    fs::write(&link, ": object.o |> echo new-link > %o |> program.exe\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));

    let conn = pool.get().unwrap();
    let dirty: i64 = conn
        .query_row(
            "SELECT count(*) FROM ModifyList WHERE id = ?1",
            [compile_rule],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(dirty, 0, "unchanged compile rule was scheduled again");
    let link_output = conn.fetch_node_by_path("./program.exe").unwrap();
    let link_rule = conn.fetch_parent_rule(link_output.get_id()).unwrap();
    let link_dirty: i64 = conn
        .query_row(
            "SELECT count(*) FROM ModifyList WHERE id = ?1",
            [link_rule],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(link_dirty, 1, "changed link rule was not scheduled");
}

fn install_fixture() -> Fixture {
    let root = Fixture(std::env::temp_dir().join(format!(
        "tuporc-install-{}-{:?}-{}", std::process::id(), std::thread::current().id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    fs::create_dir(&root.0).unwrap();
    assert_success(tuporc(&root.0, &["init"]));
    root
}

#[test]
fn build_log_context_is_file_only() {
    let root = install_fixture();
    let context = "mak2tup: /tools with spaces/mak2tup\nmake: /usr/bin/make (GNU Make 4.4)";
    let output = Command::new(env!("CARGO_BIN_EXE_tuporc"))
        .args(["build", "--log-file", "custom.log"])
        .current_dir(&root.0)
        .env("TUPORC_LOG_CONTEXT", context)
        .output()
        .unwrap();
    assert_success(output.clone());
    let log = fs::read_to_string(root.0.join("custom.log")).unwrap();
    assert!(log.starts_with("Command: "));
    assert!(log.lines().nth(1).unwrap().starts_with("tuporc: "));
    assert!(log.contains(context));
    for line in context.lines() {
        assert!(!String::from_utf8_lossy(&output.stdout).contains(line));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(line));
    }
}

#[test]
fn defineinstall_migrates_owner_id_without_replacing_tasks() {
    let root = install_fixture();
    fs::write(root.0.join("Tupfile"), "defineinstall pkg\nendinstall\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    let db = rusqlite::Connection::open(root.0.join(".tup/db")).unwrap();
    let task = || {
        db.query_row(
            "SELECT id, srcid FROM InstallTask WHERE name='pkg'",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let original = task();
    db.execute_batch("ALTER TABLE InstallTask RENAME COLUMN srcid TO owner_id;")
        .unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(task(), original);
}

#[test]
fn defineinstall_parse_reconciles_logical_commands_without_execution() {
    let root = install_fixture();
    let file = root.0.join("Tupfile");
    let recipe = "PYTHON_EXEC = python\nHW_PROJ = p\ndefineinstall install_python : base\n    # hello\n    @-$(PYTHON_EXEC) makepython $(HW_PROJ)\n    echo 'a | b' | cat ; \\\n      echo done > marker\nendinstall\ndefineinstall base\nendinstall";
    let parse = |text: &str| {
        fs::write(&file, text.replace('\n', "\r\n")).unwrap();
        assert_success(tuporc(&root.0, &["parse"]));
        assert!(!root.0.join("marker").exists());
        let db = root.0.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        let mut stmt = conn.prepare("SELECT id,script,quiet,ignore_error,fingerprint FROM InstallCommand WHERE state!='retired' ORDER BY ordinal").unwrap();
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, bool>(2)?,
                r.get::<_, bool>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    };
    let first = parse(recipe);
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].1, "python makepython p");
    assert!(first[0].2 && first[0].3);
    assert!(first[1].1.starts_with("echo 'a | b' | cat ;"));
    assert!(first[1].1.ends_with("echo done > marker"));
    assert_eq!(first, parse(&format!("# harmless comment\n{recipe}")));
    let changed = parse(&recipe.replace("HW_PROJ = p", "HW_PROJ = project"));
    assert_eq!(changed[0].0, first[0].0);
    assert_ne!(changed[0].4, first[0].4);
    assert_eq!(changed[1], first[1]);
    assert!(parse("# removed\n").is_empty());
}

#[test]
fn defineinstall_rejects_malformed_or_unresolvable_blocks() {
    let root = install_fixture();
    for body in [
        "defineinstall 123bad\nendinstall",
        "defineinstall a\n+echo test\nendinstall",
        "defineinstall a\n echo no_end\n",
        "defineinstall a\ndefineinstall b\nendinstall\nendinstall",
        "defineinstall a\nendinstall\ndefineinstall a\nendinstall",
        "defineinstall a : unknown\nendinstall",
        "defineinstall a : ../escape::b\nendinstall",
        "defineinstall a : b\nendinstall\ndefineinstall b : a\nendinstall",
    ] {
        fs::write(root.0.join("Tupfile"), body).unwrap();
        assert!(!tuporc(&root.0, &["parse"]).status.success(), "{body}");
    }
}

#[test]
fn defineinstall_retirement_waits_for_install_in_scope() {
    let root = install_fixture();
    for name in ["package", "other"] {
        fs::create_dir(root.0.join(name)).unwrap();
    }
    let owner = root.0.join("package/Tupfile");
    let output = root.0.join("staged");
    fs::write(&owner, "defineinstall pkg\n    echo data\nendinstall\n").unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    fs::write(&output, b"hello").unwrap();
    {
        let db = root.0.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        conn.execute_batch(
            "INSERT INTO Node(dir,type,name,srcid)
            SELECT 1,4,'staged',id FROM InstallCommand;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO InstallOutput SELECT srcid,id,name,'file',?1,1,1
             FROM Node WHERE name='staged'",
            [tupparser::transform::compute_hash(&output).unwrap()],
        )
        .unwrap();
        conn.execute_batch("INSERT INTO NormalLink(from_id,to_id,is_sticky,to_type)
            SELECT command,node,0,4 FROM InstallOutput;
            UPDATE InstallCommand SET state='clean',successful_fingerprint=fingerprint,generation=1;").unwrap();
    }
    fs::write(&owner, "defineinstall pkg\n invalid\n").unwrap();
    assert!(!tuporc(&root.0, &["parse"]).status.success());
    assert!(output.exists());
    fs::remove_file(&owner).unwrap();
    assert_success(tuporc(&root.0, &["parse"]));
    assert!(output.exists());
    {
        let db = root.0.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        let state: String = conn
            .query_row("SELECT state FROM InstallCommand", [], |r| r.get(0))
            .unwrap();
        assert_eq!(state, "retired");
    }
    assert_success(tuporc(&root.0, &["build", "package"]));
    assert!(output.exists());
    assert_success(tuporc(&root.0, &["install", "other"]));
    assert!(output.exists());
    assert_success(tuporc(&root.0, &["install", "package"]));
    assert!(!output.exists());
}

#[test]
fn build_defers_static_install_rules() {
    let root = install_fixture();
    fs::write(root.0.join("input.txt"), "source").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "install : input.txt |> cp %f %o |> staged.txt\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["build"]));
    assert_success(tuporc(&root.0, &[]));
    assert!(!root.0.join("staged.txt").exists());
    let db = root.0.join(".tup/db");
    let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
    let conn = pool.get().unwrap();
    let pending = conn.fetch_rules_to_run().unwrap();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].get_flags().contains('i'));
}

#[test]
fn scoped_build_skips_producers_needed_only_for_install() {
    let root = install_fixture();
    let package = root.0.join("package");
    fs::create_dir(&package).unwrap();
    fs::write(root.0.join("input.txt"), "abc").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        ": input.txt |> cp %f %o |> generated.txt\n",
    )
    .unwrap();
    fs::write(
        package.join("Tupfile"),
        "install : ../generated.txt |> cp %f %o |> staged.txt\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["build", "package"]));
    assert!(!root.0.join("generated.txt").exists());
    assert!(!package.join("staged.txt").exists());
}

#[test]
fn build_rejects_a_regular_consumer_of_an_install_output() {
    let root = install_fixture();
    fs::write(root.0.join("input.txt"), "source").unwrap();
    fs::write(root.0.join("staged.txt"), "previous install").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "install : input.txt |> cp %f %o |> staged.txt\n: staged.txt |> cp %f %o |> regular.txt\n",
    )
    .unwrap();
    let result = tuporc(&root.0, &["build"]);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && stderr.contains("depends on install"),
        "{stderr}"
    );
    assert!(!root.0.join("regular.txt").exists());
}

#[test]
fn install_runs_pending_copies_even_when_the_build_is_idle() {
    let root = install_fixture();
    let input = root.0.join("input");
    let output = root.0.join("staged");
    fs::write(&input, "first").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "defineinstall pkg\n    tup-install-copy [\"file\", \"input\", \"staged\"]\nendinstall\n",
    )
    .unwrap();
    assert_success(tuporc(&root.0, &[]));
    assert!(!output.exists());
    assert_success(tuporc(&root.0, &["install", "-k", "-j", "1", "--timings"]));
    assert_eq!(fs::read_to_string(&output).unwrap(), "first");
    fs::write(&input, "second").unwrap();
    assert_success(tuporc(&root.0, &["build"]));
    assert_eq!(fs::read_to_string(&output).unwrap(), "first");
    assert_success(tuporc(&root.0, &["install", "staged"]));
    assert_eq!(fs::read_to_string(&output).unwrap(), "second");
}

#[test]
fn rule_timings_survive_parse_and_reset_at_the_next_build() {
    let root = install_fixture();
    fs::write(root.0.join("input"), "first").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        "defineinstall pkg\n    tup-install-copy [\"file\", \"input\", \"staged\"]\nendinstall\n",
    )
    .unwrap();
    let timings = || {
        let db = root.0.join(".tup/db");
        let pool = TupConnectionPool::new(db.to_str().unwrap(), 1);
        let conn = pool.get().unwrap();
        conn.query_row(
            "SELECT num_jobs, (SELECT count(*) FROM RuleTiming),
                    (SELECT elapsed_us FROM RuleTiming JOIN InstallCommand ON id=rule_id)
             FROM BuildInfo",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .unwrap()
    };

    assert_success(tuporc(&root.0, &["install", "-j", "3"]));
    let recorded = timings();
    assert_eq!((recorded.0, recorded.1), (3, 1));
    assert!(recorded.2.unwrap() > 0);
    assert_success(tuporc(&root.0, &["parse"]));
    assert_eq!(timings(), recorded);
    let lock = fs::OpenOptions::new()
        .write(true)
        .open(root.0.join(".tup/build_lock"))
        .unwrap();
    lock.try_lock().unwrap();
    assert!(!tuporc(&root.0, &["build", "-j", "2"]).status.success());
    assert_eq!(timings(), recorded);
    lock.unlock().unwrap();
    assert_success(tuporc(&root.0, &["build", "-j", "2"]));
    assert_eq!(timings(), (2, 0, None));
    assert_success(tuporc(&root.0, &["install", "-j", "4"]));
    assert_eq!(timings(), (4, 0, None));
}

#[test]
#[ignore = "requires a live tracing backend and a POSIX shell"]
fn defineinstall_live_discovery_and_clean_restart() {
    let root = install_fixture();
    fs::write(root.0.join("input.txt"), "original").unwrap();
    fs::write(
        root.0.join("Tupfile"),
        concat!(
            ": input.txt |> cat %f > %o |> generated.txt\n",
            "defineinstall alias : runtime\n",
            "    cat installed.txt > alias.txt\n",
            "endinstall\n",
            "defineinstall runtime\n",
            "    @echo starting\n",
            "    cat generated.txt > installed.txt\n",
            "endinstall\n",
        ),
    )
    .unwrap();
    assert_success(tuporc(&root.0, &["build"]));
    assert!(root.0.join("generated.txt").is_file());
    assert!(!root.0.join("installed.txt").exists());
    assert_success(tuporc(&root.0, &["install"]));
    assert_eq!(
        fs::read_to_string(root.0.join("alias.txt")).unwrap(),
        "original"
    );
    let idle = tuporc(&root.0, &["install", "alias.txt"]);
    assert!(!String::from_utf8_lossy(&idle.stdout).contains("Run runtime"));
    assert_success(idle);
    fs::write(root.0.join("input.txt"), "changed").unwrap();
    assert_success(tuporc(&root.0, &["install", "alias.txt"]));
    assert_eq!(
        fs::read_to_string(root.0.join("alias.txt")).unwrap(),
        "changed"
    );
}
