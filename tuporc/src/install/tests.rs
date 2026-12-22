use super::*;
use manifest::{Checks, Outcome};
use std::fs;
use tupetw::{EventHeader, EventType::*};
use tupparser::transform::{InstallCommand, InstallTask};

struct Project(PathBuf);
impl Drop for Project {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn project() -> Result<(Project, Connection)> {
    let path = std::env::temp_dir().join(format!(
        "tuporc-replay-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    fs::create_dir(&path)?;
    let root = Project(path);
    fs::create_dir(root.0.join(".tup"))?;
    let db = Connection::open(root.0.join(".tup/db"))?;
    db.execute_batch(include_str!("../../../tupdb/src/sql/node_table.sql"))?;
    db.execute_batch(include_str!(
        "../../../tupdb/src/sql/dirpathbuf_temptable.sql"
    ))?;
    db.execute_batch(include_str!("../../../tupdb/src/sql/install.sql"))?;
    db.execute_batch(include_str!("../../../tupdb/src/sql/parse_env.sql"))?;
    db.execute_batch(crate::execute::VERIFIED_OUTPUT_SCHEMA)?;
    tupdb::db::reset_build_timings(&db, 2)?;
    db.execute_batch("INSERT INTO DirPathBuf VALUES(1,0,'.');
        INSERT INTO Node(id,dir,type,name) VALUES(1,0,2,'.'),(2,1,5,'Tupfile'),(3,1,1,'build'),(4,1,4,'generated');
        UPDATE Node SET srcid=3 WHERE id=4;")?;
    fs::write(root.0.join("generated"), "first")?;
    fs::create_dir(root.0.join("tree"))?;
    fs::write(root.0.join("tree/source"), "second")?;
    reconcile(&db, 2, 1, &[task("a"), task("b")])?;
    protect_manifests(&db)?;
    Ok((root, db))
}

fn task(name: &str) -> InstallTask {
    InstallTask {
        name: name.into(),
        source: "Tupfile".into(),
        line: 1,
        env: Default::default(),
        predecessors: vec![],
        commands: vec![InstallCommand {
            text: "script".into(),
            line: 2,
            quiet: true,
            ignore_error: false,
        }],
    }
}

fn replay(
    root: &Path,
    db: &Connection,
    command: &Command,
    src: &str,
    out: &str,
) -> Result<Outcome> {
    Checks::new(root)?.execute(db, command, false, |ignore| {
        fs::copy(root.join(src), root.join(out))?;
        let pid = (11_i64 << 32) | 2;
        let child = (12_i64 << 32) | 5;
        let event = |proc, kind, path: &str, n| {
            EventHeader::new(
                proc,
                pid,
                kind,
                root.join(path).to_string_lossy().into_owned(),
                n,
            )
        };
        let events = [
            EventHeader::new(
                pid - 1,
                pid - 1,
                Write,
                root.join("generated").to_string_lossy().into_owned(),
                0,
            ),
            event(pid, ProcessCreation, "", 1),
            event(child, ProcessCreation, "", 2),
            event(child, Read, src, 0),
            event(child, DirectoryEnumeration, "tree", 0),
            event(child, Open, out, 0),
            event(pid, ProcessDeletion, "", 1),
            event(child, Write, out, 0),
            event(child, ProcessDeletion, "", 0),
        ];
        assert!(trace::classify(root, ignore, 11, &events[..7]).is_err());
        Ok((
            Default::default(),
            trace::classify(root, ignore, 11, &events)?,
        ))
    })
}

fn command<'a>(plan: &'a Plan, name: &str) -> &'a Command {
    plan.commands
        .values()
        .find(|c| c.label.starts_with(name))
        .unwrap()
}

#[test]
fn plan_uses_the_owners_saved_exports() -> Result<()> {
    use tupdb::inserts::LibSqlInserts;
    let (_root, db) = project()?;
    let mut def = task("a");
    def.env
        .insert("TUP_INSTALL_TEST".into(), Some("configured".into()));
    def.env.insert("REMOVED".into(), None);
    let bindings = serde_json::to_string(&(&def.env, BTreeMap::<String, u64>::new()))?;
    db.save_tupfile_parse_env(2, "{}", &bindings)?;
    reconcile(&db, 2, 2, std::slice::from_ref(&def))?;
    let plan = Plan::load(&db)?;
    let cmd = command(&plan, "a");
    assert_eq!(cmd.env, def.env);
    assert_eq!(
        cmd.fingerprint,
        fingerprint(&cmd.dir, "script", true, false, &def.env)
    );
    Ok(())
}

#[test]
fn legacy_fingerprint_triggers_one_refresh_with_workspace_hashes() -> Result<()> {
    let (root, db) = project()?;
    let plan = Plan::load(&db)?;
    let a = command(&plan, "a");
    db.execute(
        "UPDATE InstallCommand SET state='clean', successful_fingerprint=?1 WHERE id=?2",
        ("0".repeat(64), a.id),
    )?;
    assert_eq!(
        replay(&root.0, &db, a, "generated", "one")?,
        Outcome::Published
    );
    let expected = tupparser::transform::compute_hash(root.0.join("one"))?;
    let (node, signature): (i64, String) = db.query_row(
        "SELECT node,signature FROM InstallOutput WHERE command=?1",
        [a.id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(signature, expected);
    assert_eq!(db.fetch_saved_nodesha256(node)?, expected);
    assert_eq!(replay(&root.0, &db, a, "generated", "one")?, Outcome::Clean);
    Ok(())
}

#[test]
fn replay_selective_rerun_and_shared_recursive_watch() -> Result<()> {
    let (root, db) = project()?;
    let root = &root.0;
    let plan = Plan::load(&db)?;
    let a = command(&plan, "a");
    let b = command(&plan, "b");
    assert_eq!(
        replay(root, &db, a, "generated", "one")?,
        Outcome::Published
    );
    assert_eq!(
        replay(root, &db, b, "tree/source", "two")?,
        Outcome::Published
    );
    assert_eq!(
        db.query_row("SELECT srcid FROM Node WHERE id=4", [], |r| r
            .get::<_, i64>(0))?,
        3
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM NormalLink", [], |r| r
            .get::<_, i64>(0))?,
        4
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM InstallRoot", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    reconcile(&db, 2, 2, &[task("a"), task("b")])?;
    let plan = Plan::load(&db)?;
    let a = command(&plan, "a");
    let b = command(&plan, "b");
    assert_eq!(replay(root, &db, a, "generated", "one")?, Outcome::Clean);
    fs::write(root.join("generated"), "edited")?;
    assert_eq!(
        replay(root, &db, a, "generated", "one")?,
        Outcome::Published
    );
    assert_eq!(replay(root, &db, b, "tree/source", "two")?, Outcome::Clean);
    fs::create_dir(root.join("tree/new"))?;
    assert_eq!(
        replay(root, &db, a, "generated", "one")?,
        Outcome::Published
    );
    assert_eq!(replay(root, &db, a, "generated", "one")?, Outcome::Clean);
    assert_eq!(
        replay(root, &db, b, "tree/source", "two")?,
        Outcome::Published
    );
    fs::write(root.join("tree/new/input"), "new member")?;
    assert_eq!(
        replay(root, &db, b, "tree/source", "two")?,
        Outcome::Published
    );
    Ok(())
}

#[test]
fn replay_failed_repair_conflicts_and_retirement() -> Result<()> {
    let (root, db) = project()?;
    let root = &root.0;
    let plan = Plan::load(&db)?;
    let a = command(&plan, "a");
    let b = command(&plan, "b");
    let mut checks = Checks::new(root)?;
    replay(root, &db, a, "generated", "one")?;
    let noop = |_: &ignore::gitignore::Gitignore| Ok((Default::default(), Default::default()));
    assert_eq!(checks.execute(&db, a, true, noop)?, Outcome::Published);
    assert!(replay(root, &db, b, "tree/source", "one").is_err());
    let generation = || {
        db.query_row(
            "SELECT generation FROM InstallCommand WHERE id=?1",
            [a.id],
            |r| r.get::<_, i64>(0),
        )
    };
    let last = generation()?;
    assert!(checks.execute(&db, a, false, noop).is_err());
    assert!(checks
        .execute(&db, a, false, |_| bail!("lost trace"))
        .is_err());
    assert_eq!(last, generation()?);
    assert_eq!(
        replay(root, &db, a, "generated", "one")?,
        Outcome::Published
    );
    fs::remove_file(root.join("one"))?;
    assert_eq!(
        replay(root, &db, a, "generated", "one")?,
        Outcome::Published
    );
    assert_eq!(
        replay(root, &db, b, "tree/source", "two")?,
        Outcome::Published
    );
    reconcile(&db, 2, 2, &[])?;
    assert!(root.join("one").exists());
    fs::write(root.join("two"), "external")?;
    checks.cleanup(&db, &[])?;
    assert!(!root.join("one").exists());
    assert_eq!(fs::read_to_string(root.join("two"))?, "external");
    assert!(!Plan::load(&db)?.present());
    Ok(())
}

#[test]
fn cyclic_install_definitions_report_the_predecessor() -> Result<()> {
    let (_root, db) = project()?;
    let mut a = task("a");
    let mut b = task("b");
    a.predecessors.push("b".into());
    b.predecessors.push("a".into());
    reconcile(&db, 2, 2, &[a, b])?;
    let message = protect_manifests(&db).unwrap_err().to_string();
    assert!(message.contains("Cyclic install dependency"), "{message}");
    assert!(
        message.ends_with("requires ::a") || message.ends_with("requires ::b"),
        "{message}"
    );
    Ok(())
}

#[test]
fn scheduler_waits_for_build_and_runs_named_predecessors_once() -> Result<()> {
    use crate::execute::prepare_for_execution;
    let (root, db) = project()?;
    let mut alias = task("alias");
    alias.predecessors.push("runtime".into());
    reconcile(&db, 2, 2, &[alias, task("runtime"), task("unrelated")])?;
    protect_manifests(&db)?;
    let pool = TupConnectionPool::new(root.0.join(".tup/db").to_str().unwrap(), 2);
    let options = ExecOptions {
        keep_going: true,
        ..Default::default()
    };
    let update = |fail: bool| -> Result<Vec<String>> {
        let plan = Plan::load(&db)?;
        let dag = prepare_for_execution(pool.clone(), &options.term_progress, &plan)?;
        let requested = dag.prerequisites(HashSet::from([command(&plan, "alias").task]));
        let selected = |id| requested.contains(&id);
        let mut executed = Vec::new();
        let rules = if fail {
            vec![Node::new_rule(
                3,
                1,
                "build".into(),
                "".into(),
                "".into(),
                2,
            )]
        } else {
            vec![]
        };
        plan.run(
            &pool,
            &root.0,
            &[],
            &options,
            &dag,
            selected,
            rules,
            |_| bail!("regular build failed"),
            |root, _, c, _, _| {
                let (input, output) = if c.label.starts_with("runtime") {
                    ("generated", "runtime")
                } else {
                    assert!(c.label.starts_with("alias"));
                    ("runtime", "alias")
                };
                executed.push(output.to_string());
                fs::copy(root.join(input), root.join(output))?;
                let mut seen = trace::Observations::default();
                seen.reads.insert(input.into(), Read as u8);
                seen.writes.insert(output.into());
                Ok((Default::default(), seen))
            },
        )?;
        Ok(executed)
    };
    assert!(update(true).is_err());
    assert!(!root.0.join("runtime").exists());
    assert_eq!(update(false)?, ["runtime", "alias"]);
    assert!(update(false)?.is_empty());
    fs::remove_file(root.0.join("runtime"))?;
    assert_eq!(update(false)?, ["runtime", "alias"]);
    assert!(update(false)?.is_empty());
    Ok(())
}

#[test]
fn replay_reassignment_and_declared_copy_invalidation() -> Result<()> {
    let (root, db) = project()?;
    let root = &root.0;
    let plan = Plan::load(&db)?;
    let a = command(&plan, "a");
    replay(root, &db, a, "generated", "installed")?;
    db.execute_batch(
        "INSERT INTO Node(dir,name,type,flags,srcid) VALUES(1,'static copy',1,'i',2);
        INSERT INTO NormalLink(from_id,to_id,is_sticky,to_type,srcid)
        SELECT node,last_insert_rowid(),1,1,2 FROM InstallOutput;",
    )?;
    fs::write(root.join("generated"), "replacement")?;
    replay(root, &db, a, "generated", "installed")?;
    assert_eq!(
        db.query_row("SELECT count(*) FROM ModifyList WHERE type=1", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    reconcile(&db, 2, 2, &[task("replacement")])?;
    let plan = Plan::load(&db)?;
    let replacement = command(&plan, "replacement");
    replay(root, &db, replacement, "tree/source", "installed")?;
    Checks::new(root)?.cleanup(&db, &[])?;
    assert_eq!(fs::read_to_string(root.join("installed"))?, "second");
    assert_eq!(
        db.query_row("SELECT srcid FROM Node WHERE name='installed'", [], |r| r
            .get::<_, i64>(
            0
        ))?,
        replacement.id
    );
    Ok(())
}

#[test]
fn replay_unproven_files_and_partial_attempts() -> Result<()> {
    let (root, db) = project()?;
    let root = &root.0;
    let mut plan = Plan::load(&db)?;
    let id = command(&plan, "a").id;
    let a = plan.commands.get_mut(&id).unwrap();
    a.ignore = true;
    let mut checks = Checks::new(root)?;
    let exit_failure = || {
        #[cfg(unix)]
        use std::os::unix::process::ExitStatusExt;
        #[cfg(windows)]
        use std::os::windows::process::ExitStatusExt;
        std::process::ExitStatus::from_raw(256)
    };
    let attempt = |path: &str| {
        fs::write(root.join(path), "partial")?;
        let mut seen = trace::Observations::default();
        seen.writes.insert(path.into());
        Ok((exit_failure(), seen))
    };
    fs::write(root.join("source"), "original")?;
    assert!(checks
        .execute(&db, a, false, |_| attempt("source"))
        .is_err());
    assert_eq!(
        checks.execute(&db, a, false, |_| attempt("new"))?,
        Outcome::Incomplete
    );
    assert_eq!(
        replay(root, &db, a, "generated", "new")?,
        Outcome::Published
    );
    assert_eq!(
        checks.execute(&db, a, true, |_| attempt("partial"))?,
        Outcome::Incomplete
    );
    fs::write(root.join("partial"), "external edit")?;
    assert!(replay(root, &db, a, "generated", "partial").is_err());
    Ok(())
}

fn declared_task(name: &str, fields: &[&str]) -> InstallTask {
    let mut task = task(name);
    task.commands[0].text = format!(
        "tup-install-copy {}",
        serde_json::to_string(fields).unwrap()
    );
    task
}

fn run_declared(root: &Path, db: &Connection, command: &Command) -> Result<Outcome> {
    Checks::new(root)?.execute(db, command, false, |_| {
        bail!("declared copy invoked a shell")
    })
}

#[test]
fn install_inputs_require_a_declared_chain_between_tasks() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    let plan = Plan::load(&db)?;
    replay(root, &db, command(&plan, "a"), "generated", "runtime")?;
    let error = replay(root, &db, command(&plan, "b"), "runtime", "stage").unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("Missing dependency") && message.contains("runtime"),
        "{message}"
    );

    let mut after_a = task("after_a");
    after_a.predecessors.push("a".into());
    let mut b = task("b");
    b.predecessors.push("after_a".into());
    reconcile(&db, 2, 2, &[task("a"), after_a, b])?;
    protect_manifests(&db)?;
    let plan = Plan::load(&db)?;
    let consumer = command(&plan, "b");
    assert_eq!(
        replay(root, &db, consumer, "runtime", "stage")?,
        Outcome::Published
    );
    assert_eq!(
        replay(root, &db, consumer, "runtime", "stage")?,
        Outcome::Clean
    );

    // The recorded input alone must not authorize the next install.
    db.execute(
        "DELETE FROM InstallPredecessor WHERE task=?1",
        [consumer.task],
    )?;
    let error = replay(root, &db, consumer, "runtime", "stage").unwrap_err();
    assert!(error.to_string().contains("Missing dependency"), "{error}");
    Ok(())
}

#[test]
fn install_commands_in_one_task_must_read_in_recipe_order() -> Result<()> {
    let (project, db) = project()?;
    let mut pack = task("pack");
    pack.commands.push(InstallCommand {
        text: "second".into(),
        line: 3,
        quiet: true,
        ignore_error: false,
    });
    reconcile(&db, 2, 2, &[pack])?;
    let plan = Plan::load(&db)?;
    let mut commands: Vec<_> = plan.commands.values().collect();
    commands.sort_by_key(|c| &plan.order[&c.id]);
    replay(&project.0, &db, commands[0], "generated", "first")?;
    replay(&project.0, &db, commands[1], "first", "second")?;
    db.execute("UPDATE InstallCommand SET ordinal=1-ordinal", [])?;
    let error = replay(&project.0, &db, commands[1], "first", "second").unwrap_err();
    assert!(error.to_string().contains("Missing dependency"), "{error}");
    Ok(())
}

#[test]
fn install_accepts_build_side_outputs_but_checks_install_side_outputs() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    fs::write(root.join("debug.pdb"), "symbols")?;
    let tasks = [
        task("script"),
        declared_task("copy", &["file", "debug.pdb", "staged.pdb"]),
    ];
    reconcile(&db, 2, 2, &tasks)?;
    let plan = Plan::load(&db)?;
    let copy = || run_declared(root, &db, command(&plan, "copy"));
    let shell = || {
        replay(
            root,
            &db,
            command(&plan, "script"),
            "debug.pdb",
            "other.pdb",
        )
    };
    assert_eq!(copy()?, Outcome::Published);
    assert_eq!(fs::read_to_string(root.join("staged.pdb"))?, "symbols");
    // Older workspaces may still have a build-side attribution for this PDB.
    db.execute("INSERT INTO ObservedOutput VALUES (3, './debug.pdb')", [])?;
    assert_eq!(copy()?, Outcome::Clean);
    assert_eq!(shell()?, Outcome::Published);
    db.execute("UPDATE Node SET flags='i' WHERE id=3", [])?;
    let copy = copy().unwrap_err();
    let shell = shell().unwrap_err();
    for error in [copy, shell] {
        let message = error.to_string();
        assert!(message.contains("Missing dependency"), "{message}");
        assert!(message.contains("debug.pdb"), "{message}");
    }
    Ok(())
}

#[test]
fn declared_copy_can_take_over_an_explicit_glob_exclusion() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    fs::write(root.join("tree/log4cxx.dll"), "mdi")?;
    fs::write(root.join("tree/other.dll"), "other")?;
    let mut tasks = [
        declared_task("mdi", &["glob", "tree/*.dll", "bin/*.dll"]),
        declared_task("later", &["file", "generated", "bin/log4cxx.dll"]),
    ];
    reconcile(&db, 2, 2, &tasks)?;
    let plan = Plan::load(&db)?;
    let mdi = command(&plan, "mdi");
    run_declared(root, &db, mdi)?;
    let error = run_declared(root, &db, command(&plan, "later")).unwrap_err();
    assert!(error.to_string().contains("Ownership conflict"), "{error}");
    assert_eq!(fs::read_to_string(root.join("bin/log4cxx.dll"))?, "mdi");

    tasks[0] = declared_task("mdi", &["glob", "tree/*.dll", "bin/*.dll", "log4cxx.dll"]);
    reconcile(&db, 2, 3, &tasks)?;
    let plan = Plan::load(&db)?;
    let later = command(&plan, "later");
    assert_eq!(command(&plan, "mdi").id, mdi.id);
    run_declared(root, &db, command(&plan, "mdi"))?;
    assert_eq!(run_declared(root, &db, later)?, Outcome::Published);
    assert_eq!(fs::read_to_string(root.join("bin/log4cxx.dll"))?, "first");
    assert_eq!(manifest::outputs(&db, mdi.id)?[0].0, "bin/other.dll");
    let node = manifest::outputs(&db, later.id)?[0].3;
    let owners: Vec<i64> = db
        .prepare("SELECT from_id FROM NormalLink WHERE to_id=?1")?
        .query_map([node], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(owners, [later.id]);
    for name in ["mdi", "later"] {
        assert_eq!(
            run_declared(root, &db, command(&plan, name))?,
            Outcome::Clean
        );
    }
    Ok(())
}

#[test]
fn declared_copies_adopt_preserve_and_refuse_regular_producers() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    fs::write(root.join("same"), "first")?;
    fs::write(root.join("different"), "local legacy data")?;
    let tasks = [
        declared_task("same", &["file", "generated", "same"]),
        declared_task("different", &["file", "generated", "different"]),
        declared_task("new", &["file", "generated", "new"]),
        declared_task("conflict", &["file", "tree/source", "generated"]),
    ];
    reconcile(&db, 2, 2, &tasks)?;
    let plan = Plan::load(&db)?;
    for name in ["same", "different", "new"] {
        let c = command(&plan, name);
        assert_eq!(run_declared(root, &db, c)?, Outcome::Published);
        assert_eq!(run_declared(root, &db, c)?, Outcome::Clean);
        assert_eq!(fs::read_to_string(root.join(name))?, "first");
    }
    let saved = fs::read_dir(root.join(".tup/install-adoption"))?
        .next()
        .unwrap()?
        .path();
    assert_eq!(fs::read_to_string(saved)?, "local legacy data");
    assert_eq!(
        db.query_row("SELECT SUM(created) FROM InstallOutput", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    let error = run_declared(root, &db, command(&plan, "conflict")).unwrap_err();
    assert!(error.to_string().contains("already generated"), "{error}");
    assert_eq!(fs::read_to_string(root.join("generated"))?, "first");

    db.execute(
        "UPDATE InstallCommand SET state='retired' WHERE id IN (SELECT command FROM InstallOutput)",
        [],
    )?;
    Checks::new(root)?.cleanup(&db, &[])?;
    assert!(root.join("same").is_file());
    assert!(root.join("different").is_file());
    assert!(!root.join("new").exists());
    Ok(())
}

#[test]
fn declared_copy_reads_and_rechecks_workspace_directory_aliases() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    let outside = tempfile::tempdir()?;
    fs::write(outside.path().join("first"), "payload")?;
    #[cfg(windows)]
    assert!(std::process::Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/j"])
        .arg(root.join("packages"))
        .arg(outside.path())
        .output()?
        .status
        .success());
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path(), root.join("packages"))?;
    reconcile(
        &db,
        2,
        2,
        &[
            declared_task("copy", &["tree", "packages", "stage"]),
            declared_task("blocked", &["file", "generated", "packages/blocked"]),
        ],
    )?;
    let plan = Plan::load(&db)?;
    let c = command(&plan, "copy");
    assert_eq!(run_declared(root, &db, c)?, Outcome::Published);
    assert_eq!(run_declared(root, &db, c)?, Outcome::Clean);
    fs::create_dir(outside.path().join("new"))?;
    fs::write(outside.path().join("new/leaf"), "growth")?;
    assert_eq!(run_declared(root, &db, c)?, Outcome::Published);
    assert_eq!(fs::read_to_string(root.join("stage/new/leaf"))?, "growth");
    assert_eq!(run_declared(root, &db, c)?, Outcome::Clean);
    let watch: String = db.query_row("SELECT path FROM InstallRoot", [], |r| r.get(0))?;
    assert_eq!(watch, "packages");
    assert!(run_declared(root, &db, command(&plan, "blocked")).is_err());
    assert!(!outside.path().join("blocked").exists());
    Ok(())
}

#[test]
fn retiring_static_install_rule_keeps_declared_adoption_candidate() -> Result<()> {
    let (project, db) = project()?;
    let root = &project.0;
    db.execute("UPDATE Node SET flags='i' WHERE id=3", [])?;
    db.execute("INSERT INTO ChangeList(id,type,change) VALUES(4,4,1)", [])?;
    reconcile(
        &db,
        2,
        2,
        &[declared_task("copy", &["file", "tree/source", "generated"])],
    )?;
    protect_manifests(&db)?;
    assert_eq!(
        db.query_row("SELECT type FROM Node WHERE id=4", [], |r| r
            .get::<_, i64>(0))?,
        0
    );
    assert!(!db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ChangeList WHERE id=4 AND change=1)",
        [],
        |r| r.get::<_, bool>(0)
    )?);
    assert_eq!(fs::read_to_string(root.join("generated"))?, "first");
    let plan = Plan::load(&db)?;
    assert_eq!(
        run_declared(root, &db, command(&plan, "copy"))?,
        Outcome::Published
    );
    assert_eq!(fs::read_to_string(root.join("generated"))?, "second");
    Ok(())
}
