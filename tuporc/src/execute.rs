use crate::build_graph::BuildGraph;
use crate::eyre::WrapErr;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::thread;
use std::thread::yield_now;
use std::time::{Duration, Instant};

use crossbeam::channel::{Receiver, Select, SelectedOperation};
//use ex::shell;
#[cfg(windows)]
use crate::elevation::TraceSession;
use eyre::{eyre, Report, Result};
use log::debug;
use parking_lot::Mutex;
use regex::Regex;
use tupdb::db::{
    start_io_connection, Node, TupConnection, TupConnectionPool, TupConnectionRef, TupTransaction,
};
#[cfg(not(windows))]
use tupetw::DynDepTracker as TraceSession;
use tupetw::{EventHeader, EventType};
use tupparser::buffers::{BufferObjects, PathBuffers};
use tupparser::decode::decode_group_captures;
use tupparser::statements::{Loc, TupLoc};
use tupparser::transform::{apply_exports, ExportedEnv};
use tupparser::{PathDescriptor, TupPathDescriptor};

use crate::parse::ConnWrapper;
use crate::tasks::{task_name, Task, TaskTargets};
use crate::TermProgress;
use crate::{cancellation, scan};
use tupdb::db::RowType;
use tupdb::db::RowType::Excluded;
use tupdb::deletes::LibSqlDeletes;
use tupdb::error::{AnyError, DbResult};
use tupdb::inserts::LibSqlInserts;
use tupdb::queries::{LibSqlQueries, TraceEvent};

#[derive(Debug, Clone)]
struct PoisonedState {
    keep_going: bool,
    poisoned: Arc<AtomicBool>,
    errors: Arc<Mutex<Vec<Report>>>,
    diagnostics: Arc<Mutex<Vec<String>>>,
}

impl PoisonedState {
    fn new(keep_going: bool) -> Self {
        Self {
            keep_going,
            poisoned: Arc::new(AtomicBool::new(false)),
            errors: Arc::new(Mutex::new(Vec::new())),
            diagnostics: Arc::new(Mutex::new(Vec::new())),
        }
    }
    fn record_error(&self, err: Report) {
        let mut guard = self.errors.lock();
        guard.push(err);
        if !self.keep_going {
            self.poisoned.store(true, Ordering::SeqCst);
        }
    }
    fn record_rule_failure(&self, progress: &TermProgress, headline: &str, details: &str) {
        self.record_error(eyre!(
            "{headline} Fail{}",
            console::strip_ansi_codes(details)
        ));
        progress.println_rule(headline, true, details);
    }

    fn record_diagnostics(
        &self,
        progress: &TermProgress,
        rule: &str,
        directory: &Path,
        text: &str,
        failed: bool,
    ) {
        if text.is_empty() {
            return;
        }
        let text = color_rule_diagnostics(text, progress.rule_style(), failed);
        let directory = directory.display();
        progress.eprintln(&format!(
            "{rule} diagnostics:\nWorking directory: {directory}\n{text}"
        ));
        self.diagnostics
            .lock()
            .push(format!("{rule}:\nWorking directory: {directory}\n{text}"));
    }

    fn finish_execution(&self, progress: &TermProgress) -> Result<()> {
        let error = self.take_errors().or_else(|| {
            self.should_stop()
                .then(|| eyre!("Build stopped before all rules could be executed"))
        });
        let diagnostics = std::mem::take(&mut *self.diagnostics.lock());
        if diagnostics.is_empty() {
            return error.map_or(Ok(()), Err);
        }
        let summary = format!("Rule diagnostics:\n\n{}", diagnostics.join("\n\n"));
        if let Some(error) = error {
            return Err(eyre!("{error}\n\n{summary}"));
        }
        progress.eprintln(&summary);
        Ok(())
    }

    fn take_errors(&self) -> Option<Report> {
        let mut guard = self.errors.lock();
        if guard.is_empty() {
            return None;
        }
        let errors = std::mem::take(&mut *guard);
        let details = errors
            .iter()
            .map(|err| format!("{err:#}"))
            .collect::<Vec<_>>()
            .join("\n\n");
        Some(eyre!(
            "Build failed ({} errors).\n\n{details}",
            errors.len()
        ))
    }
    fn should_stop(&self) -> bool {
        cancellation::requested() || self.poisoned.load(Ordering::SeqCst)
    }
}
fn cycle_error(term_progress: &TermProgress, cycle: Vec<i64>) -> Report {
    term_progress.abandon(&term_progress.get_main(), "Cyclic dependency detected!");
    let path = cycle
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(" -> ");
    eyre!("Dependency links would form a cycle:\n  full cycle: {path}")
}

pub(crate) fn prepare_for_execution(
    connection_pool: TupConnectionPool,
    term_progress: &TermProgress,
    plan: &crate::install::Plan,
) -> Result<BuildGraph> {
    term_progress.clear();
    term_progress.set_message("Preparing for execution");
    let mut conn = connection_pool.get()?;
    let mut graph = BuildGraph::default();
    let install_destinations: Vec<_> = plan.edges.iter().map(|&(_, to)| to).collect();
    let install_destinations = serde_json::to_string(&install_destinations)?;
    conn.for_each_build_graph_link(&install_destinations, |from, to| {
        graph.add_edge(i64::from(from), i64::from(to));
        Ok(())
    })?;
    for &(from, to) in &plan.edges {
        graph.add_edge(from, to);
    }
    if graph.sort().is_ok() {
        return Ok(graph);
    }

    // Replay competing observations in their original order using one database snapshot.
    drop(graph);
    let tx = conn.deferred_transaction()?;
    let mut graph = BuildGraph::default();
    tx.for_each_link_with_origin(|from, to, observed| {
        if !observed {
            graph.add_edge(i64::from(from), i64::from(to));
        }
        Ok(())
    })?;
    for &(from, to) in &plan.edges {
        graph.add_edge(from, to);
    }
    graph
        .sort()
        .map_err(|cycle| cycle_error(term_progress, cycle))?;
    let mut cyclic_edges = Vec::new();
    tx.for_each_link_with_origin(|from, to, observed| {
        if observed {
            let (from, to) = (i64::from(from), i64::from(to));
            if let Err(cycle) = graph.try_add_edge(from, to) {
                if plan.contains(from) || plan.contains(to) {
                    return Err(AnyError::from(
                        cycle_error(term_progress, cycle).to_string(),
                    ));
                }
                cyclic_edges.push((from, to));
            }
        }
        Ok(())
    })?;
    graph
        .sort()
        .map_err(|cycle| cycle_error(term_progress, cycle))?;
    for (from, to) in &cyclic_edges {
        tx.delete_observed_input(*from, *to)?;
    }
    tx.commit()?;
    for (from, to) in cyclic_edges {
        log::warn!(
            "Discarded observed input {from} -> {to} because it would create a dependency cycle"
        );
    }
    Ok(graph)
}

#[derive(Debug, Clone)]
pub(crate) struct ExecOptions {
    pub keep_going: bool, // keep going even if some rules fail
    pub term_progress: TermProgress,
    pub num_jobs: usize, // number of parallel jobs
    pub profile: crate::build_profile::BuildProfile,
    pub previous_mean_rule_time: Option<Duration>,
    pub timeout: std::time::Duration, // timeout for each rule
    /// Verbose output
    #[allow(unused)]
    pub verbose: bool,
}
impl Default for ExecOptions {
    fn default() -> Self {
        let profile = crate::build_profile::BuildProfile::detect();
        Self {
            keep_going: false,
            term_progress: TermProgress::new("Executing rules"),
            num_jobs: profile.default_jobs(),
            profile,
            previous_mean_rule_time: None,
            verbose: false,
            timeout: std::time::Duration::from_secs(15 * 60), // timeout for each rule
        }
    }
}

pub(crate) fn execute_targets(
    connection_pool: &TupConnectionPool,
    target: &[String],
    root: PathBuf,
    exec_options: &ExecOptions,
    install: bool,
    tasks: &TaskTargets,
) -> Result<()> {
    let ordered = tasks.ordered()?;
    execute_selected(
        connection_pool,
        target,
        &root,
        exec_options,
        install,
        &ordered,
    )?;
    run_tasks(&root, &ordered, exec_options)
}

fn execute_selected(
    connection_pool: &TupConnectionPool,
    target: &[String],
    root: &Path,
    exec_options: &ExecOptions,
    install: bool,
    tasks: &[Task<'_>],
) -> Result<()> {
    cancellation::check()?;
    let io_pool = start_io_connection(1)?;
    io_pool
        .get()?
        .reset_dynamic_io()
        .wrap_err("Clearing trace events from previous updates")?;

    let plan = if install {
        crate::install::Plan::load(&*connection_pool.get()?)?
    } else {
        crate::install::Plan::build_only(&*connection_pool.get()?)?
    };
    let dag = prepare_for_execution(connection_pool.clone(), &exec_options.term_progress, &plan)?;

    let tup_connection = connection_pool.get()?;
    let mut target_ids = get_target_ids(&tup_connection, root, target)?;
    for task in tasks {
        for input in &task.recipe.inputs {
            let path = PathDescriptor::default().join(task.dir)?.join(input)?;
            let path = path.get_path_ref().as_path();
            let dir = path.parent().unwrap_or(Path::new("."));
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            let node = tup_connection
                .fetch_dirid_by_path(dir)
                .and_then(|id| tup_connection.fetch_node_by_dir_and_name_raw(id, &name))
                .wrap_err_with(|| {
                    format!("Missing prerequisite {input} for task '{}'", task.name)
                })?;
            if node.is_generated() {
                if !install && plan.contains(node.get_srcid()) {
                    return Err(eyre!(
                        "Task '{}' depends on install output {input}",
                        task.name
                    ));
                }
                target_ids.insert(node.get_srcid());
            }
        }
    }
    let no_targets = tasks.is_empty() && !target.is_empty() && target_ids.is_empty();
    if !install {
        // An install-only target must not pull sibling producers into a scoped build.
        target_ids.retain(|&id| !plan.contains(id));
    }
    let requested = if target_ids.is_empty() {
        target_ids
    } else {
        dag.prerequisites(target_ids)
    };
    let selected =
        |id| (target.is_empty() || requested.contains(&id)) && (install || !plan.contains(id));
    reschedule_stale_presence_outputs(&tup_connection, root, selected)?;
    let tup_connection_ref = tup_connection.as_ref();
    let conn_wrapper = ConnWrapper::new(&tup_connection_ref);
    let f = |node: Node| -> DbResult<Node> {
        let rule_id = node.get_id();
        let rule_ref = TupLoc::new(
            &TupPathDescriptor::default(),
            &Loc::new(node.get_srcid() as _, 0, 0),
        );
        let rule_string = node.get_name();
        let new_name = decode_group_captures(
            &conn_wrapper,
            &rule_ref,
            rule_id,
            node.get_dir(),
            rule_string,
        );
        if matches!(new_name, Cow::Borrowed(_)) {
            return Ok(node); // no replacements done
        }

        Ok(Node::new_rule(
            node.get_id(),
            node.get_dir(),
            new_name.to_string(),
            node.get_display_str().to_string(),
            node.get_flags().to_string(),
            node.get_srcid() as _,
        ))
    };
    let rule_nodes = tup_connection.fetch_rules_to_run()?;
    if no_targets && !rule_nodes.is_empty() && !plan.present() {
        return Err(eyre!("No rules found for targets: {:?}", target));
    }
    let rule_nodes = rule_nodes
        .into_iter()
        .filter(|node| selected(node.get_id()))
        .map(f)
        .collect::<DbResult<Vec<Node>>>()?;
    cancellation::check()?;
    if rule_nodes.is_empty() && !plan.present() {
        if !tasks.is_empty() {
            return Ok(());
        }
        exec_options.term_progress.finish_main("Nothing to do");
        crate::build_log::stdout(format_args!("Nothing to do"));
        return Ok(());
    }
    drop(tup_connection);
    if !install {
        plan.validate_build(&rule_nodes, &dag)?;
    }
    if plan.present() {
        return plan.run(
            connection_pool,
            root,
            target,
            exec_options,
            &dag,
            selected,
            rule_nodes,
            |batch| {
                let io_conn = io_pool.get()?;
                io_conn.reset_dynamic_io()?;
                exec_nodes_to_run(
                    connection_pool.clone(),
                    batch,
                    &dag,
                    root,
                    exec_options,
                    io_conn,
                )
            },
            crate::install::trace_command,
        );
    }
    execute_rule_phases(rule_nodes, &dag, |phase, rules| {
        let io_conn = io_pool.get()?;
        if phase == RulePhase::Install {
            // Each trace session can reuse process IDs and generation numbers.
            io_conn.reset_dynamic_io()?;
            crate::build_log::stdout(format_args!("Executing install rules"));
        }
        exec_nodes_to_run(
            connection_pool.clone(),
            rules,
            &dag,
            root,
            exec_options,
            io_conn,
        )
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RulePhase {
    Build,
    Install,
}

fn execute_rule_phases(
    rules: Vec<Node>,
    dag: &BuildGraph,
    mut execute: impl FnMut(RulePhase, Vec<Node>) -> Result<()>,
) -> Result<()> {
    let (install, build): (Vec<_>, Vec<_>) = rules
        .into_iter()
        .partition(|rule| rule.get_flags().contains(tupparser::INSTALL_FLAG));

    // A phase boundary must never reverse a dependency through a file or group.
    if !install.is_empty() && !build.is_empty() {
        let consumers: HashMap<_, _> = build.iter().map(|r| (r.get_id(), r)).collect();
        for producer in &install {
            for descendant in dag.descendants(producer.get_id()) {
                if let Some(consumer) = consumers.get(&descendant) {
                    return Err(eyre!(
                        "Regular rule '{}' depends on install rule '{}'",
                        rule_label(consumer),
                        rule_label(producer)
                    ));
                }
            }
        }
    }
    // Execution returns only after trace verification, even with -k.
    if !build.is_empty() {
        execute(RulePhase::Build, build)?;
    }
    if !install.is_empty() {
        execute(RulePhase::Install, install)?;
    }
    Ok(())
}

// An observed write records a producer without granting ownership for cleanup.
pub(crate) const VERIFIED_OUTPUT_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS VerifiedOutput (
        output_id INTEGER PRIMARY KEY REFERENCES Node(id) ON DELETE CASCADE,
        rule_id INTEGER NOT NULL REFERENCES Node(id) ON DELETE CASCADE,
        hash TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS ObservedOutput (
        rule_id INTEGER NOT NULL REFERENCES Node(id) ON DELETE CASCADE,
        path TEXT NOT NULL,
        PRIMARY KEY (path, rule_id)
    );
    CREATE INDEX IF NOT EXISTS ObservedOutputRule ON ObservedOutput(rule_id)";

fn output_key(path: &str) -> String {
    let mut key = tupdb::db::db_path_str(workspace_path(path));
    if cfg!(windows) {
        key.make_ascii_lowercase();
    }
    key
}

// Within a phase, only Tupfile edges establish ordering on a clean build.
fn ordered_before(db: &rusqlite::Connection, writer: i64, reader: i64) -> Result<bool> {
    Ok(db.ordered_by_phase(writer, reader)? || db.has_declared_prerequisite(reader, writer)?)
}

struct ReaderOrder<'a> {
    db: &'a rusqlite::Connection,
    reader: i64,
    prerequisites: Option<HashSet<i64>>,
}

impl ReaderOrder<'_> {
    fn ordered_after(&mut self, writer: i64) -> Result<bool> {
        if self.prerequisites.is_none() {
            self.prerequisites = Some(self.db.fetch_declared_prerequisites(self.reader)?);
        }
        Ok(self
            .prerequisites
            .as_ref()
            .is_some_and(|ids| ids.contains(&writer))
            || self.db.ordered_by_phase(writer, self.reader)?)
    }
}

fn dependency_hint(db: &rusqlite::Connection, writer: i64, reader: i64) -> Result<String> {
    // A rule publishes its group through its declared outputs, even when the
    // missing dependency was detected through a side effect of that rule.
    let group = db.fetch_dependency_group(writer, reader)?;
    let fallback = "Add an explicit input or group dependency.";
    let Some((id, name, group_dir, rule_dir)) = group else {
        return Ok(fallback.into());
    };
    // A consumer that contributes to the group would depend on itself.
    if ordered_before(db, reader, id)? {
        return Ok(fallback.into());
    }
    let Some(dir) = pathdiff::diff_paths(workspace_path(&group_dir), workspace_path(&rule_dir))
    else {
        return Ok(fallback.into());
    };
    let input = dir
        .join(format!("<{name}>"))
        .to_string_lossy()
        .replace('\\', "/");
    Ok(format!(
        "Add `{input}` after `|` in the inputs of rule {reader}."
    ))
}

pub(crate) fn check_input_order(
    db: &rusqlite::Connection,
    reader: i64,
    label: &str,
    path: &str,
) -> Result<()> {
    check_observed_input_order(db, reader, label, path, |writer| {
        ordered_before(db, writer, reader)
    })
}

fn check_observed_input_order(
    db: &rusqlite::Connection,
    reader: i64,
    label: &str,
    path: &str,
    mut is_ordered: impl FnMut(i64) -> Result<bool>,
) -> Result<()> {
    for id in db.fetch_observed_writers(&output_key(path), reader)? {
        if !is_ordered(id)? {
            return Err(eyre!(
                "Missing dependency: {label} reads {path}, an undeclared output of rule {id}. \
                 Declare the output. {}",
                dependency_hint(db, id, reader)?
            ));
        }
    }
    Ok(())
}

fn reschedule_stale_presence_outputs(
    conn: &TupConnection,
    root: &Path,
    is_requested: impl Fn(i64) -> bool,
) -> Result<()> {
    conn.execute_batch(VERIFIED_OUTPUT_SCHEMA)?;
    conn.execute(
        "DELETE FROM ObservedOutput WHERE NOT EXISTS
         (SELECT 1 FROM LiveNode WHERE id = ObservedOutput.rule_id AND type = ?1)",
        [RowType::Rule as u8],
    )?;
    let mut stale_owners = HashSet::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT rule.id, dir.name, output.name, verified.hash
             FROM LiveNode rule
             JOIN LiveNode output ON output.srcid = rule.id
             JOIN DirPathBuf dir ON dir.id = output.dir
             LEFT JOIN VerifiedOutput verified
               ON verified.output_id = output.id AND verified.rule_id = rule.id
             WHERE rule.type = ?1 AND output.type = ?2 AND instr(rule.flags, ?3) > 0
               AND NOT EXISTS (SELECT 1 FROM ModifyList WHERE id = rule.id)",
        )?;
        let outputs = stmt.query_map(
            (
                RowType::Rule as u8,
                RowType::GenF as u8,
                tupparser::OUTPUT_PRESENCE_FLAG.to_string(),
            ),
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )?;
        for output in outputs {
            let (owner, directory, filename, saved_hash) = output?;
            if stale_owners.contains(&owner) || !is_requested(owner) {
                continue;
            }
            let path = root.join(directory).join(filename);
            // A file replacement can preserve its modification time.
            if saved_hash.is_none_or(|saved| {
                !tupparser::transform::compute_hash(&path).is_ok_and(|current| current == saved)
            }) {
                debug!(
                    "Scheduling owner {owner}: output {} is stale",
                    path.display()
                );
                stale_owners.insert(owner);
            }
        }
    }
    if !stale_owners.is_empty() {
        let tx = conn.unchecked_transaction()?;
        for owner in stale_owners {
            tx.mark_modified(owner, &RowType::Rule)?;
        }
        tx.mark_rules_with_changed_io()?;
        tx.commit()?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ProcReceivers {
    child_id_receiver: Receiver<CompletedRule>,
    trace_receiver: Receiver<EventHeader>,
    spawned_child_id_receiver: Receiver<u32>,
    end_completed_child_ids: bool,
    end_spawned_child_ids: bool,
    end_trace: bool,
}

impl ProcReceivers {
    fn new(
        child_id_receiver: Receiver<CompletedRule>,
        trace_receiver: Receiver<EventHeader>,
        spawned_child_id_receiver: Receiver<u32>,
    ) -> Self {
        Self {
            child_id_receiver,
            trace_receiver,
            spawned_child_id_receiver,
            end_completed_child_ids: false,
            end_spawned_child_ids: false,
            end_trace: false,
        }
    }
    fn is_empty(&self) -> bool {
        self.end_completed_child_ids && self.end_spawned_child_ids && self.end_trace
    }
    fn commands_finished(&self) -> bool {
        self.end_completed_child_ids && self.end_spawned_child_ids
    }

    fn get_index<'a, P: 'a>(
        receiver: &'a Receiver<P>,
        condition: bool,
        select: &mut Select<'a>,
    ) -> usize {
        if condition {
            usize::MAX
        } else {
            select.recv(receiver)
        }
    }

    fn handle_child_ids<'a>(
        &'a self,
        operation: SelectedOperation<'a>,
        rules_to_verify: &mut RulesToVerify,
    ) -> Result<bool> {
        let mut end_receive = false;
        if let Ok(completed) = {
            operation.recv(&self.child_id_receiver).map_err(|_| {
                debug!("no more children  expected");
                end_receive = true;
            })
        } {
            log::info!(
                "Child id {} finished executing rule: {}",
                completed.pid,
                completed.name
            );
            rules_to_verify
                .timings
                .push((completed.id, completed.elapsed));
            if completed.succeeded {
                rules_to_verify
                    .to_verify
                    .push((completed.pid, completed.id, completed.name));
            }
        }
        Ok(end_receive)
    }

    fn handle_trace(
        &self,
        operation: SelectedOperation,
        root: &Path,
        rule_generations: &mut HashMap<u32, u32>,
        io_conn: &mut IoConn,
    ) -> Result<bool> {
        let r = &self.trace_receiver;
        let mut end = false;
        if let Ok(evt_header) = operation.recv(r).map_err(|_| {
            debug!("no more trace events expected");
            end = true;
        }) {
            io_conn.sampled_peak = io_conn.sampled_peak.max(1 + r.len());
            let mut raw_events = 0;
            let batch = std::iter::once(evt_header).chain(r.try_iter().take(511));
            let tx = io_conn
                .conn
                .unchecked_transaction()
                .wrap_err("Could not start an I/O trace batch")?;
            let mut file_events = HashSet::new();
            for event in batch {
                raw_events += 1;
                if event.get_event_type() == EventType::ProcessCreation
                    && event.get_process_id() == event.get_parent_process_id()
                    && event.get_process_gen() == event.get_parent_process_gen()
                {
                    rule_generations.insert(event.get_process_id(), event.get_process_gen());
                }
                io_conn
                    .insert_trace(root, &event, &mut file_events)
                    .wrap_err("Could not record file I/O")?;
            }
            tx.commit()
                .wrap_err("Could not commit the I/O trace batch")?;
            io_conn.raw_events += raw_events;
            io_conn.file_rows += file_events.len() as u64;
        }
        Ok(end)
    }

    fn handle_spawned_child(
        &self,
        operation: SelectedOperation,
        children: &mut std::collections::BTreeSet<u32>,
    ) -> bool {
        let r = &self.spawned_child_id_receiver;
        let mut end = false;
        if let Ok(child_id) = operation.recv(r).map_err(|_| {
            debug!("no more spawned children expected");
            end = true;
        }) {
            children.insert(child_id);
        }
        end
    }

    fn should_break(
        &self,
        index_spawned_child: usize,
        index_trace: usize,
        index_child_ids: usize,
    ) -> bool {
        if self.end_spawned_child_ids && index_spawned_child != usize::MAX {
            return true;
        }
        if self.end_trace && index_trace != usize::MAX {
            return true;
        }
        if self.end_completed_child_ids && index_child_ids != usize::MAX {
            return true;
        }
        false
    }
    fn process_sel<'a>(
        &'a mut self,
        rules_to_verify: &mut RulesToVerify,
        root: &Path,
        rule_generations: &mut HashMap<u32, u32>,
        io_conn: &mut IoConn,
        children: &mut std::collections::BTreeSet<u32>,
    ) -> Result<(usize, usize, usize)> {
        {
            let ref mut sel = Select::new();
            let index_child_ids =
                Self::get_index(&self.child_id_receiver, self.end_completed_child_ids, sel);
            let index_trace = Self::get_index(&self.trace_receiver, self.end_trace, sel);
            let index_spawned_child = Self::get_index(
                &self.spawned_child_id_receiver,
                self.end_spawned_child_ids,
                sel,
            );

            for _ in 0..32 {
                let Ok(operation) = sel.try_select() else {
                    break;
                };
                match operation.index() {
                    i if i == index_child_ids => {
                        self.end_completed_child_ids =
                            self.handle_child_ids(operation, rules_to_verify)?;
                    }
                    i if i == index_trace => {
                        self.end_trace =
                            self.handle_trace(operation, root, rule_generations, io_conn)?;
                    }
                    i if i == index_spawned_child => {
                        self.end_spawned_child_ids = self.handle_spawned_child(operation, children);
                    }
                    _ => {
                        unreachable!("unexpected index");
                    }
                }
                if self.should_break(index_spawned_child, index_trace, index_child_ids) {
                    break;
                }
            }
            Ok((index_child_ids, index_trace, index_spawned_child))
        }
    }
}

fn get_target_ids(conn: &TupConnection, root: &Path, targets: &[String]) -> Result<HashSet<i64>> {
    let dir = std::env::current_dir()?;
    let bo = BufferObjects::new(root);
    let dir_desc = bo
        .add_abs(&dir)
        .wrap_err("While adding current directory to path list")?;
    let mut dir_ids = Vec::new();
    let mut rule_ids = HashSet::new();
    for t in targets {
        if task_name(Path::new(t)).is_some() {
            continue;
        }
        let path_desc = dir_desc.join(t.as_str())?;
        let path = bo.get_path(&path_desc);
        match conn.fetch_dirid_by_path(path.as_path()) {
            Ok(id) => dir_ids.push(id),
            Err(error) => {
                let owner = conn.query_row(
                    "SELECT c.task FROM InstallOutput o JOIN InstallCommand c ON c.id=o.command
                    WHERE o.kind='file' AND o.path=?1 AND c.state!='retired'",
                    [workspace_path(&path.to_string())
                        .to_string_lossy()
                        .replace('\\', "/")],
                    |r| r.get::<_, i64>(0),
                );
                if let Ok(id) = owner {
                    rule_ids.insert(id);
                } else {
                    return Err(error).wrap_err_with(|| format!("Target not found: {}", t));
                }
            }
        }
    }
    let mut visited = HashSet::new();
    while let Some(dirid) = dir_ids.pop() {
        if !visited.insert(dirid) {
            continue;
        }
        conn.for_each_rule_in_dir(dirid, |rule_id| {
            rule_ids.insert(rule_id);
            Ok(())
        })?;
        conn.for_each_subdirectory(dirid, |child_id, _| {
            dir_ids.push(child_id);
            Ok(())
        })?;
    }
    Ok(rule_ids)
}
struct RunningChild {
    child: Child,
    rule_id: i64,
    display: String,
    command_output: String,
    directory: PathBuf,
    required_outputs: Vec<String>,
    started: Instant,
    timeout_start: Instant,
    stdout: Option<OutputReader>,
    stderr: Option<OutputReader>,
}

struct OutputReader {
    output: Arc<Mutex<Vec<u8>>>,
    handle: thread::JoinHandle<std::io::Result<()>>,
}

fn read_output(mut stream: impl Read + Send + 'static) -> OutputReader {
    let output = Arc::new(Mutex::new(Vec::new()));
    let buffer = output.clone();
    let handle = thread::spawn(move || {
        let mut chunk = [0; 8192];
        loop {
            let count = stream.read(&mut chunk)?;
            if count == 0 {
                return Ok(());
            }
            buffer.lock().extend_from_slice(&chunk[..count]);
        }
    });
    OutputReader { output, handle }
}

fn stop_after_setup_error(child: &mut Child, error: &str) -> Report {
    let cleanup = match child.try_wait() {
        Ok(Some(_)) => Ok(()),
        Ok(None) => child.kill().and_then(|_| child.wait().map(|_| ())),
        Err(e) => Err(e),
    };
    match cleanup {
        Ok(()) => eyre!("{error}"),
        Err(e) => eyre!("{error}; could not stop rule process: {e}"),
    }
}

fn execute_rule(
    rule_node: &Node,
    exports: &ExportedEnv,
    dirpath: &Path,
    spawned_child_id_sender: Option<&crossbeam::channel::Sender<u32>>,
    declared_outputs: Vec<String>,
    verbose: bool,
) -> Result<Arc<Mutex<RunningChild>>> {
    for path in &declared_outputs {
        if let Some(parent) = Path::new(path).parent() {
            if !parent.is_dir() {
                std::fs::create_dir_all(parent).wrap_err_with(|| {
                    format!("Could not create output directory {}", parent.display())
                })?;
            }
        }
    }
    let required_outputs = if rule_node
        .get_flags()
        .contains(tupparser::OUTPUT_PRESENCE_FLAG)
    {
        declared_outputs
    } else {
        Vec::new()
    };
    let command_line = rule_node.get_name();
    let mut cmd = tupcompat::shell(command_line);
    apply_exports(&mut cmd, exports);
    cmd.current_dir(dirpath);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows::Win32::System::Threading::CREATE_NO_WINDOW;

        // A rule must not change the console mode while indicatif is drawing.
        cmd.creation_flags(CREATE_NO_WINDOW.0);
    }

    let started = Instant::now();
    let mut ch = cmd.spawn().wrap_err("Failed to start rule")?;
    let ch_id = ch.id();
    let stdout = read_output(ch.stdout.take().expect("stdout was piped"));
    let stderr = read_output(ch.stderr.take().expect("stderr was piped"));
    if command_line.len() > 8000 {
        if let Some(mut stdin) = ch.stdin.take() {
            use std::io::Write;
            if let Err(e) = stdin.write_all(command_line.as_bytes()) {
                return Err(stop_after_setup_error(
                    &mut ch,
                    &format!("Failed to send rule command: {e}"),
                ));
            }
        }
    }
    if let Some(sender) = spawned_child_id_sender {
        if let Err(e) = sender.send(ch_id) {
            return Err(stop_after_setup_error(
                &mut ch,
                &format!("Failed to track rule process: {e}"),
            ));
        }
    }

    Ok(Arc::new(Mutex::new(RunningChild {
        child: ch,
        rule_id: rule_node.get_id(),
        display: rule_label(rule_node).into_owned(),
        command_output: rule_command_output(rule_node, verbose),
        directory: dirpath.to_owned(),
        required_outputs,
        started,
        timeout_start: Instant::now(),
        stdout: Some(stdout),
        stderr: Some(stderr),
    })))
}

fn run_tasks(root: &Path, tasks: &[Task<'_>], opts: &ExecOptions) -> Result<()> {
    if tasks.is_empty() {
        return Ok(());
    }
    let progress = TermProgress::new("Running tasks");
    let total = tasks
        .iter()
        .map(|task| task.recipe.commands.len() as u64)
        .sum();
    progress.set_rule_execution_len(total, indicatif::ProgressState::eta);
    let batch = Mutex::new(RuleBatchProgress::default());
    let state = PoisonedState::new(opts.keep_going);
    let mut failed = HashSet::new();
    for task in tasks {
        cancellation::check()?;
        if state.should_stop() {
            break;
        }
        if task
            .recipe
            .dependencies
            .iter()
            .any(|dep| failed.contains(&(task.dir, dep.as_str())))
        {
            failed.insert((task.dir, task.name));
            continue;
        }
        let dir = root.join(task.dir);
        for line in &task.recipe.commands {
            cancellation::check()?;
            let rule = Node::new_task(
                0,
                0,
                line.trim_start().to_owned(),
                format!("&task{{{}}}", task.name),
                String::new(),
                0,
            );
            let child = execute_rule(&rule, task.env, &dir, None, Vec::new(), opts.verbose)?;
            if !wait_for_children(state.clone(), child, &progress, &batch, &opts.timeout).succeeded
            {
                failed.insert((task.dir, task.name));
                break;
            }
        }
    }
    progress.finish_main("Done running tasks");
    state.finish_execution(&progress)
}

#[derive(Default)]
struct RuleBatchProgress {
    end: usize,
    size: usize,
    later_waves: usize,
    total_rule_seconds: f64,
    timing_samples: usize,
}

impl RuleBatchProgress {
    fn record_elapsed(&mut self, elapsed: Duration) {
        self.total_rule_seconds += elapsed.as_secs_f64();
        self.timing_samples += 1;
    }

    fn eta(&self, jobs: usize, completed: usize) -> Option<Duration> {
        if self.timing_samples == 0 {
            return None;
        }
        // shortcut: use the same duration for every rule, refine if rule runtimes vary widely.
        let remaining = self.end.saturating_sub(completed).min(self.size);
        let batch_waves = self.size.div_ceil(jobs) as f64;
        let remaining_waves =
            self.later_waves as f64 + batch_waves * remaining as f64 / self.size.max(1) as f64;
        let mean_seconds = self.total_rule_seconds / self.timing_samples as f64;
        Some(Duration::try_from_secs_f64(mean_seconds * remaining_waves).unwrap_or(Duration::MAX))
    }
}

#[derive(Default)]
struct TupfileJobSlots {
    active: usize,
    waiting: VecDeque<usize>,
}

fn exec_nodes_to_run(
    connection_pool: TupConnectionPool,
    mut valid_rules: Vec<Node>,
    dag: &BuildGraph,
    root: &Path,
    exec_options: &ExecOptions,
    io_conn: TupConnection,
) -> Result<()> {
    cancellation::check()?;
    // order the rules based on their dependencies
    let keep_going = exec_options.keep_going;
    let verbose = exec_options.verbose;
    let num_threads = exec_options.num_jobs;
    let term_progress = &exec_options.term_progress;
    let timeout = &exec_options.timeout;
    let conn = connection_pool.get()?;
    let rule_limits = tupdb::db::load_rule_parallelism(&conn)?;
    let mut tupfile_limits: HashMap<_, _> = tupdb::db::load_tupfile_parallelism(&conn)?
        .into_iter()
        .map(|(id, limit)| (id, limit.get() as usize))
        .collect();
    for (id, memory) in tupdb::db::load_tupfile_job_memory(&conn)? {
        if let Some(jobs) = exec_options.profile.memory_jobs(memory) {
            tupfile_limits
                .entry(id)
                .and_modify(|limit| *limit = (*limit).min(jobs))
                .or_insert(jobs);
        }
    }
    let (trace_sender, trace_receiver) = crossbeam::channel::unbounded();
    let (completed_child_id_sender, completed_child_id_receiver) = crossbeam::channel::unbounded();
    let (spawned_child_id_sender, spawned_child_id_receiver) = crossbeam::channel::unbounded();
    let topo_order = dag.rule_batches(valid_rules.iter().map(Node::get_id));
    let mut batch_sizes = BTreeMap::new();
    for v in valid_rules.iter() {
        *batch_sizes.entry(topo_order[&v.get_id()]).or_insert(0usize) += 1;
    }
    let poisoned = PoisonedState::new(keep_going);
    let num_threads = num_threads.min(valid_rules.len());
    let eta_jobs = num_threads.max(1);
    let mut later_waves = batch_sizes
        .values()
        .map(|size| size.div_ceil(eta_jobs))
        .sum();
    let mut batch_progress = RuleBatchProgress {
        later_waves,
        ..Default::default()
    };
    // Give history one sample's weight so this run can quickly correct it.
    if let Some(previous_mean) = exec_options.previous_mean_rule_time {
        batch_progress.record_elapsed(previous_mean);
    }
    let batch_progress = Arc::new(Mutex::new(batch_progress));
    let current_batch = Arc::clone(&batch_progress);
    term_progress.set_rule_execution_len(valid_rules.len() as u64, move |state| {
        current_batch
            .lock()
            .eta(eta_jobs, state.pos() as usize)
            .unwrap_or_else(|| state.eta())
    });
    valid_rules.sort_by_key(|rule| topo_order[&rule.get_id()]);
    let mut rule_paths = Vec::with_capacity(valid_rules.len());
    let mut exports = HashMap::new();
    {
        for r in valid_rules.iter() {
            let owner = r.get_srcid();
            if let std::collections::hash_map::Entry::Vacant(entry) = exports.entry(owner) {
                entry.insert(crate::parse::load_exports(&conn, owner)?);
            }
            let path = conn.fetch_dirpath(r.get_dir()).map_err(|_| {
                AnyError::from(format!(
                    "unable to fetch dirpath {} for rule: {}",
                    r.get_dir(),
                    rule_label(r)
                ))
            })?;
            let mut declared_outputs = Vec::new();
            conn.for_each_rule_output(r.get_id(), |output| {
                if output.is_file() {
                    declared_outputs.push(output.get_name().to_owned());
                }
                Ok(())
            })
            .wrap_err_with(|| format!("Could not load declared outputs for {}", rule_label(r)))?;
            rule_paths.push((path, declared_outputs));
        }
    }
    drop(conn);
    cancellation::check()?;
    let mut min_idx = 0;

    #[cfg(windows)]
    let tracker = TraceSession::start(trace_sender)?;
    #[cfg(not(windows))]
    let tracker = {
        let mut tracker = TraceSession::build(std::process::id(), trace_sender);
        #[cfg(target_os = "linux")]
        tracker.start_build_trace()?;
        #[cfg(not(target_os = "linux"))]
        tracker.start_and_process()?;
        tracker
    };
    let thread_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads + 1)
        .build()
        .expect("Failed to build thread pool to execute rules");
    // Windows can reuse a PID after the last process handle closes.
    // Retain the rule handles until the trace listener finishes verification.
    #[cfg(windows)]
    let mut traced_children = Vec::with_capacity(valid_rules.len());
    // Keep the blocking coordinator on the caller so every pool worker can make progress.
    let res = thread_pool.in_place_scope(|s| -> Result<()> {
        {
            let poisoned = poisoned.clone();
            let mut tracker = tracker;
            let proc_receivers = ProcReceivers::new(
                completed_child_id_receiver,
                trace_receiver,
                spawned_child_id_receiver,
            );
            let pool = connection_pool.clone();
            let term_progress = term_progress.clone();
            s.spawn(move |_| {
                let mut conn = pool.get().expect("Failed to get connection from pool");
                if let Err(e) = listen_to_processes(
                    &mut conn,
                    io_conn,
                    root,
                    || Ok(tracker.try_stop()?),
                    poisoned.clone(),
                    proc_receivers,
                    &term_progress,
                ) {
                    poisoned.poisoned.store(true, Ordering::SeqCst);
                    poisoned.record_error(e.wrap_err("Error while listening to processes"));
                }
            });
        }
        for size in batch_sizes.into_values() {
            let max_idx = min_idx + size;
            later_waves -= size.div_ceil(eta_jobs);
            {
                let mut progress = batch_progress.lock();
                progress.end = max_idx;
                progress.size = size;
                progress.later_waves = later_waves;
            }
            let (child_to_wait_tx, child_to_wait_rx) =
                crossbeam::channel::unbounded::<(Arc<Mutex<RunningChild>>, usize)>();
            let (finished_tx, finished_rx) = crossbeam::channel::unbounded();
            let mut ready = VecDeque::new();
            let mut deferred = HashMap::<i64, VecDeque<usize>>::new();
            let mut reserved = HashMap::<i64, usize>::new();
            // Reserve up to the cap in each group. A saturated group must not
            // keep an independent rule from using an available global slot.
            for j in min_idx..max_idx {
                if let Some(limit) = rule_limits.get(&valid_rules[j].get_id()) {
                    let count = reserved.entry(limit.group_id).or_default();
                    if *count == limit.max_jobs.get() as usize {
                        deferred.entry(limit.group_id).or_default().push_back(j);
                        continue;
                    }
                    *count += 1;
                }
                ready.push_back(j);
            }
            let mut tupfile_slots = HashMap::<i64, TupfileJobSlots>::new();
            let mut release_slots =
                |job: usize,
                 tupfile_slots: &mut HashMap<i64, TupfileJobSlots>,
                 ready: &mut VecDeque<usize>| {
                    let rule = &valid_rules[job];
                    if let Some(queue) = rule_limits
                        .get(&rule.get_id())
                        .and_then(|limit| deferred.get_mut(&limit.group_id))
                    {
                        ready.extend(queue.pop_front());
                    }
                    if let Some(slots) = tupfile_slots.get_mut(&rule.get_srcid()) {
                        slots.active -= 1;
                        ready.extend(slots.waiting.pop_front());
                    }
                };

            let wg = crossbeam::sync::WaitGroup::new();
            for _ in 0..num_threads {
                let poisoned = poisoned.clone();
                let child_to_wait_rx = child_to_wait_rx.clone();
                let completed_child_id_sender = completed_child_id_sender.clone();
                let wg = wg.clone();
                let term_progress = term_progress.clone();
                let finished_tx = finished_tx.clone();
                let batch_progress = Arc::clone(&batch_progress);
                s.spawn(move |_| {
                    while let Ok((child, job)) = child_to_wait_rx.recv() {
                        let completed = wait_for_children(
                            poisoned.clone(),
                            child,
                            &term_progress,
                            &batch_progress,
                            &timeout,
                        );
                        let _ = completed_child_id_sender.send(completed);
                        let _ = finished_tx.send(job);
                    }
                    drop(wg);
                });
            }
            drop(child_to_wait_rx);
            drop(finished_tx);

            let mut running = 0;
            while !poisoned.should_stop() && (running > 0 || !ready.is_empty()) {
                if running == num_threads || ready.is_empty() {
                    release_slots(finished_rx.recv()?, &mut tupfile_slots, &mut ready);
                    running -= 1;
                    continue;
                }
                let j = ready.pop_front().unwrap();
                let rule_node = &valid_rules[j];
                let tupfile = rule_node.get_srcid();
                if let Some(limit) = tupfile_limits.get(&tupfile) {
                    let slots = tupfile_slots.entry(tupfile).or_default();
                    if slots.active == *limit {
                        slots.waiting.push_back(j);
                        continue;
                    }
                    slots.active += 1;
                }
                let (directory, declared_outputs) = &mut rule_paths[j];
                match execute_rule(
                    rule_node,
                    &exports[&tupfile],
                    directory,
                    Some(&spawned_child_id_sender),
                    std::mem::take(declared_outputs),
                    verbose,
                ) {
                    Ok(child) => {
                        #[cfg(windows)]
                        traced_children.push(Arc::clone(&child));
                        child_to_wait_tx.send((child, j)).unwrap();
                        running += 1;
                    }
                    Err(e) => {
                        let details = format_rule_failure(
                            directory,
                            &rule_command_output(rule_node, verbose),
                            &format!("{e:#}"),
                        );
                        poisoned.record_rule_failure(
                            term_progress,
                            &rule_label(rule_node),
                            &details,
                        );
                        term_progress.update_main();
                        release_slots(j, &mut tupfile_slots, &mut ready);
                    }
                }
            }
            drop(child_to_wait_tx);

            wg.wait(); // wait for all processes to finish before next topo order rules are executed
            min_idx = max_idx;

            if poisoned.should_stop() {
                break;
            }
        }
        drop(completed_child_id_sender);
        drop(spawned_child_id_sender);
        Ok(())
    });
    #[cfg(windows)]
    drop(traced_children);
    term_progress.finish_main("Finished executing rules");
    if let Err(err) = res {
        poisoned.record_error(err);
    }
    poisoned.finish_execution(term_progress)
}

fn wait_for_children(
    poisoned: PoisonedState,
    child: Arc<Mutex<RunningChild>>,
    term_progress: &TermProgress,
    batch_progress: &Mutex<RuleBatchProgress>,
    timeout: &Duration,
) -> CompletedRule {
    let mut ch = child.lock();
    let id = ch.child.id();
    let mut join_output = true;
    let mut outcome = loop {
        match ch.child.try_wait() {
            Ok(Some(status)) => {
                break if status.success() {
                    Ok(())
                } else {
                    Err(format!("exited with {status}"))
                }
            }
            Err(e) => {
                let _ = ch.child.kill();
                let _ = ch.child.wait();
                join_output = false;
                break Err(format!("could not wait for process: {e}"));
            }
            Ok(None) if ch.timeout_start.elapsed() > *timeout => {
                let result = ch.child.kill().and_then(|_| ch.child.wait());
                join_output = false;
                break Err(match result {
                    Ok(_) => format!("timed out after {} seconds", timeout.as_secs()),
                    Err(e) => format!(
                        "timed out after {} seconds; could not stop process: {e}",
                        timeout.as_secs()
                    ),
                });
            }
            Ok(None) if poisoned.should_stop() => {
                let result = ch.child.kill().and_then(|_| ch.child.wait());
                join_output = false;
                break Err(match result {
                    Ok(_) => "cancelled after another failure".to_owned(),
                    Err(e) => format!("could not stop cancelled process: {e}"),
                });
            }
            Ok(None) => thread::sleep(Duration::from_millis(5)),
        }
    };
    let elapsed = ch.started.elapsed();
    let RunningChild {
        rule_id,
        display,
        command_output,
        directory,
        required_outputs,
        stdout,
        stderr,
        ..
    } = &mut *ch;
    let mut captured_stdout = String::new();
    let mut captured_stderr = String::new();
    for (name, reader, captured) in [
        (
            "stdout",
            stdout.take().expect("stdout reader already joined"),
            &mut captured_stdout,
        ),
        (
            "stderr",
            stderr.take().expect("stderr reader already joined"),
            &mut captured_stderr,
        ),
    ] {
        if join_output || reader.handle.is_finished() {
            match reader.handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    let error = format!("could not read {name}: {e}");
                    outcome = Err(match outcome {
                        Ok(()) => error,
                        Err(reason) => format!("{reason}; {error}"),
                    });
                }
                Err(_) => {
                    let error = format!("{name} reader panicked");
                    outcome = Err(match outcome {
                        Ok(()) => error,
                        Err(reason) => format!("{reason}; {error}"),
                    });
                }
            }
        }
        *captured = clean_rule_output(&reader.output.lock());
    }
    // Presence is known at process exit, before downstream rules can use these files.
    let outcome = outcome.and_then(|()| check_required_outputs(required_outputs));
    let mut output = std::mem::take(command_output);
    let stdout = outcome
        .is_ok()
        .then(|| strip_filename_echo(&captured_stdout, display))
        .flatten()
        .unwrap_or(&captured_stdout);
    let (stdout, mut diagnostics) = split_rule_stdout(stdout.trim_end());
    if !stdout.is_empty() {
        output.push('\n');
        output.push_str(&stdout);
    }
    let stderr = captured_stderr.trim_end();
    if !stderr.is_empty() {
        if !diagnostics.is_empty() {
            diagnostics.push('\n');
        }
        diagnostics.push_str(stderr);
    }
    let failed = outcome.is_err();
    if !failed {
        batch_progress.lock().record_elapsed(elapsed);
    }
    term_progress.update_main();
    if let Err(reason) = outcome {
        let details = format_rule_failure(directory, &output, &reason);
        poisoned.record_rule_failure(term_progress, display, &details);
    } else {
        term_progress.println_rule(display, false, &output);
    }
    poisoned.record_diagnostics(term_progress, display, directory, &diagnostics, failed);
    CompletedRule {
        pid: id,
        id: *rule_id,
        name: std::mem::take(display),
        succeeded: !failed,
        elapsed,
    }
}

fn strip_filename_echo<'a>(stdout: &'a str, label: &str) -> Option<&'a str> {
    // MSVC prints the source filename before any diagnostics.
    let (first_line, rest) = stdout.split_once('\n').unwrap_or((stdout, ""));
    (Path::new(label).extension().is_some() && first_line.trim() == label).then_some(rest)
}

static RULE_DIAGNOSTIC: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|:\s+)\s*(warning|(?:fatal )?error|note)(?: [a-z]+[0-9]+|\[[^\]]+\])?\s*:")
        .unwrap()
});

fn split_rule_stdout(stdout: &str) -> (String, String) {
    // Some tools, including MSVC, emit diagnostics on stdout.
    let (diagnostics, output): (Vec<_>, Vec<_>) = stdout
        .lines()
        .partition(|line| RULE_DIAGNOSTIC.is_match(line));
    (output.join("\n"), diagnostics.join("\n"))
}

fn color_rule_diagnostics(text: &str, style: console::Style, failed: bool) -> String {
    let warning = style.clone().yellow();
    let error = style.red();
    text.lines()
        .map(|line| {
            let severity = RULE_DIAGNOSTIC
                .captures(line)
                .and_then(|matched| matched.get(1));
            let style = match severity {
                Some(level) if level.as_str().eq_ignore_ascii_case("warning") => &warning,
                Some(level) if level.as_str().eq_ignore_ascii_case("note") => {
                    return line.to_owned()
                }
                Some(_) => &error,
                None if failed && !line.is_empty() => &error,
                None => return line.to_owned(),
            };
            style.apply_to(line).to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn check_required_outputs(paths: &[String]) -> std::result::Result<(), String> {
    for path in paths {
        let metadata = std::fs::metadata(path)
            .map_err(|error| format!("Declared output file {path} is unavailable: {error}"))?;
        if !metadata.is_file() {
            return Err(format!("Declared output {path} is not a file"));
        }
    }
    Ok(())
}

fn rule_label(rule: &Node) -> Cow<'_, str> {
    let display = rule.get_display_str().trim();
    if !display.is_empty() {
        return Cow::Borrowed(display);
    }

    const MAX_WORD_CHARS: usize = 24;
    let mut words = rule.get_name().split_whitespace();
    let Some(first) = words.next() else {
        return Cow::Borrowed("");
    };
    let mut last = words.by_ref().rev().take(3).collect::<Vec<_>>();
    let mut preview = String::new();
    let mut append_word = |word: &str| {
        if !preview.is_empty() {
            preview.push(' ');
        }
        if let Some((end, _)) = word.char_indices().nth(MAX_WORD_CHARS) {
            preview.push_str(&word[..end]);
            preview.push_str("...");
        } else {
            preview.push_str(word);
        }
    };
    append_word(first);
    if words.next().is_some() {
        append_word("...");
    }
    while let Some(word) = last.pop() {
        append_word(word);
    }
    Cow::Owned(preview)
}

fn rule_command_output(rule: &Node, verbose: bool) -> String {
    let command = rule.get_name();
    if verbose {
        format!("\nCommand:\n{command}")
    } else {
        String::new()
    }
}

fn clean_rule_output(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    console::strip_ansi_codes(&text)
        .replace("\r\n", "\n")
        .replace('\r', "\n")
}

fn format_rule_failure(directory: &Path, output: &str, reason: &str) -> String {
    format!(
        "\nWorking directory: {}{output}\nRule failed: {reason}",
        directory.display()
    )
}

struct ProcessIOChecker<'a> {
    conn: TupConnectionRef<'a>,
}

struct IoConn<'b> {
    conn: &'b TupConnection,
    path_ids: HashMap<String, i64>,
    readers: HashMap<i64, Vec<i64>>,
    // An exclusive creation is a candidate until the same rule unlinks it.
    exclusive_files: HashMap<(u32, u32, i64), bool>,
    raw_events: u64,
    file_rows: u64,
    sampled_peak: usize,
}

#[derive(Debug)]
struct CompletedRule {
    pid: u32,
    id: i64,
    name: String,
    succeeded: bool,
    elapsed: Duration,
}

#[derive(Default)]
struct RulesToVerify {
    to_verify: Vec<(u32, i64, String)>,
    timings: Vec<(i64, Duration)>,
}

impl<'a> ProcessIOChecker<'a> {
    fn fetch_node_by_id(&self, node_id: i64) -> Result<Node> {
        let node = self
            .conn
            .fetch_node_by_id(node_id)?
            .ok_or_else(|| eyre!("Node with id {} not found", node_id))?;
        Ok(node)
    }
    fn fetch_outputs(&mut self, rule_id: i32) -> Result<Vec<Node>> {
        //let fetch_outputs = self.fetch_rule_outputs(rule_id)?;
        let mut nodes = Vec::new();
        self.conn.for_each_rule_output(rule_id as _, |node| {
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
    }

    fn fetch_flags(&mut self, rule_id: i32) -> Result<String> {
        let flags = self.conn.fetch_flags(rule_id as _)?;
        Ok(flags)
    }

    fn mark_rule_succeeded(conn: &mut TupConnection, rule_id: i64, root: &Path) -> Result<()> {
        let outputs = ProcessIOChecker {
            conn: conn.as_ref(),
        }
        .fetch_outputs(rule_id as _)?;
        let verify_content = conn
            .fetch_flags(rule_id)?
            .contains(tupparser::OUTPUT_PRESENCE_FLAG);
        let tx = conn.deferred_transaction()?;
        for output in outputs.iter().filter(|output| output.is_file()) {
            let path = root.join(output.get_name());
            let metadata = match scan::metadata(&path) {
                Ok(metadata) if metadata.is_file() => metadata,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error)
                        .wrap_err_with(|| format!("Could not stat {}", path.display()))
                }
            };
            let mtime = metadata.file_mtime();
            if verify_content
                || mtime != output.get_mtime()
                || tx.fetch_saved_nodesha256(output.get_id()).is_err()
            {
                let hash = tupparser::transform::compute_hash(&path)
                    .wrap_err_with(|| format!("Could not hash {}", path.display()))?;
                tx.update_mtime(output.get_id(), mtime)?;
                tx.upsert_node_sha(output.get_id(), &hash)?;
                if verify_content {
                    tx.save_verified_output(output.get_id(), rule_id, &hash)?;
                }
            }
        }
        tx.mark_rule_succeeded(rule_id)?;
        tx.commit()?;
        Ok(())
    }

    fn traced_file(
        &self,
        trace: &TraceEvent,
        path_nodes: &mut ObservedPathNodes,
        timings: Option<&mut VerificationTimings>,
    ) -> Result<Option<(i64, RowType)>> {
        Ok(match path_nodes.entry(trace.path_id) {
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let lookup =
                    time_verification(timings.map(|timings| &mut timings.path_lookups), || {
                        self.conn.fetch_node_by_path(&trace.path)
                    });
                let input = match lookup {
                    Ok(node) if node.is_file() => Some((node.get_id(), *node.get_type())),
                    Ok(_) => None,
                    Err(error) if error.is_query_returned_no_rows() => None,
                    Err(error) => return Err(error.into()),
                };
                *entry.insert(input)
            }
        })
    }

    fn unordered_readers(
        &self,
        file_id: Option<i64>,
        writer: i64,
        traced_readers: &[i64],
    ) -> Result<Vec<Node>> {
        let mut candidates = traced_readers.to_vec();
        if let Some(id) = file_id {
            candidates.extend(self.conn.fetch_file_readers(id, writer)?);
        }
        candidates.sort_unstable();
        candidates.dedup();
        let mut readers = Vec::new();
        for id in candidates {
            if id != writer && !ordered_before(&self.conn, writer, id)? {
                readers.push(self.fetch_node_by_id(id)?);
            }
        }
        Ok(readers)
    }

    fn check_generated_input(
        &self,
        order: &mut ReaderOrder<'_>,
        label: &str,
        id: i64,
        path: &str,
    ) -> Result<()> {
        let reader = order.reader;
        let writer = self.conn.fetch_generated_input_writer(id, reader)?;
        if let Some(writer) = writer {
            if !order.ordered_after(writer)? {
                let producer = self.fetch_node_by_id(writer)?;
                return Err(eyre!(
                    "Missing dependency: rule {reader} ({label}) reads {path} generated by \
                     rule {writer} ({}). {}",
                    rule_label(&producer),
                    dependency_hint(&self.conn, writer, reader)?
                ));
            }
        }
        Ok(())
    }

    fn record_observed_input(
        &self,
        rule: &Node,
        trace: &TraceEvent,
        path_nodes: &mut ObservedPathNodes,
        linked_inputs: &mut HashSet<i64>,
        mut timings: Option<&mut VerificationTimings>,
    ) -> Result<()> {
        let input = self.traced_file(trace, path_nodes, timings.as_deref_mut())?;
        let Some((input_id, input_type)) = input else {
            return Ok(());
        };
        if input_type.is_generated() && !rule.get_flags().contains(tupparser::INSTALL_FLAG)
            && (trace.kind == EventType::Read as u8 || trace.kind == EventType::MapFile as u8)
            && self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM LiveNode n JOIN LiveNode producer ON n.srcid=producer.id
                 WHERE n.id=?1 AND instr(producer.flags,'i')>0)", [input_id],
                |row| row.get::<_,bool>(0))?
        {
            return Err(eyre!("Regular rule {} depends on install product {}", rule.get_id(), trace.path));
        }
        // Opening another rule's output can be a probe without reading it.
        if (input_type.is_generated() && trace.kind != EventType::Read as u8)
            || !linked_inputs.insert(input_id)
        {
            return Ok(());
        }
        let inserted = time_verification(
            timings
                .as_deref_mut()
                .map(|timings| &mut timings.link_updates),
            || {
                self.conn
                    .insert_observed_link(input_id, rule.get_id(), *rule.get_type())
            },
        )?;
        if let Some(timings) = timings {
            timings.link_insert_attempts += 1;
            timings.link_rows_inserted += u64::from(inserted);
        }
        Ok(())
    }
}

type ObservedPathNodes = HashMap<i64, Option<(i64, RowType)>>;

#[derive(Default)]
struct VerificationState {
    path_nodes: ObservedPathNodes,
    retry_readers: HashMap<i64, RowType>,
}

impl<'b> IoConn<'b> {
    fn new(conn: &'b mut TupConnection) -> Result<Self> {
        Ok(Self {
            conn,
            path_ids: HashMap::new(),
            readers: HashMap::new(),
            exclusive_files: HashMap::new(),
            raw_events: 0,
            file_rows: 0,
            sampled_peak: 0,
        })
    }

    // A reader may be verified after its writer, even in a later batch.
    fn index_readers(
        &mut self,
        rules: &[(u32, i64, String)],
        generations: &HashMap<u32, u32>,
    ) -> Result<()> {
        if rules.len() < 2 {
            return Ok(());
        }
        let processes: HashMap<_, _> = rules
            .iter()
            .filter_map(|(pid, id, _)| Some(((*pid, *generations.get(pid)?), *id)))
            .collect();
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT path_id, pid, gen FROM DynIO
             WHERE typ IN (?1, ?2) AND path_id IN
                 (SELECT path_id FROM DynIO WHERE typ IN (?3, ?4, ?5))",
        )?;
        let mut rows = stmt.query((
            EventType::Read as u8,
            EventType::MapFile as u8,
            EventType::Write as u8,
            EventType::CreateOrOverwrite as u8,
            EventType::ExclusiveCreate as u8,
        ))?;
        while let Some(row) = rows.next()? {
            let process = (row.get(1)?, row.get(2)?);
            if let Some(&reader) = processes.get(&process) {
                self.readers.entry(row.get(0)?).or_default().push(reader);
            }
        }
        Ok(())
    }

    fn fetch_io(&self, child_id: u32, generation: Option<u32>) -> Result<Vec<TraceEvent>> {
        #[cfg(windows)]
        if generation.is_none() {
            return Ok(Vec::new());
        }
        self.conn
            .fetch_io_with_path_ids(i64::from(child_id), generation)
            .wrap_err_with(|| format!("Could not read the I/O trace for process {child_id}"))
    }

    fn insert_trace_row(
        &mut self,
        path: &str,
        pid: i64,
        generation: i64,
        kind: u8,
        child_count: i64,
    ) -> Result<()> {
        let path_id = match self.path_ids.get(path) {
            Some(id) => *id,
            None => {
                let id = self.conn.intern_trace_path(path)?;
                self.path_ids.insert(path.to_owned(), id);
                id
            }
        };
        self.conn
            .insert_trace_with_path_id(path_id, pid, generation, kind, child_count)?;
        Ok(())
    }

    fn insert_trace(
        &mut self,
        root: &Path,
        evt_header: &EventHeader,
        file_events: &mut HashSet<(u32, u32, u8, String)>,
    ) -> Result<()> {
        let file_path = evt_header.get_file_path();
        let process_id = evt_header.get_process_id();
        let process_gen = evt_header.get_process_gen();
        let parent_process_id = evt_header.get_parent_process_id();
        let event_type = evt_header.get_event_type();
        let child_cnt = evt_header.get_child_cnt() as i32;
        match event_type {
            EventType::ProcessCreation | EventType::ProcessDeletion => {
                if process_id == 0 {
                    return Ok(());
                }
                self.insert_trace_row(
                    file_path.as_str(),
                    process_id as _,
                    process_gen as _,
                    event_type as u8,
                    child_cnt as _,
                )?;
            }

            EventType::Open
            | EventType::Read
            | EventType::Write
            | EventType::Delete
            | EventType::MapFile
            | EventType::DirectoryEnumeration
            | EventType::CreateOrOverwrite
            | EventType::ExclusiveCreate
            | EventType::ExclusiveUnlink => {
                // only add paths relative to root
                if let Some(rel_path) = pathdiff::diff_paths(Path::new(file_path.as_str()), root) {
                    if !rel_path.starts_with("..") {
                        if event_type == EventType::Write {
                            debug!("Write recvd for {} by process id:{}", file_path, process_id);
                        }
                        if event_type == EventType::Read || event_type == EventType::Open {
                            debug!(
                                "Open/Read recvd for {} by process id:{}",
                                file_path, process_id
                            );
                        }
                        if event_type == EventType::Delete {
                            debug!(
                                "Delete recvd for {} by process id:{}",
                                file_path, process_id
                            );
                        }

                        let path = rel_path.to_string_lossy();
                        let generation = evt_header.get_parent_process_gen();
                        let kind = event_type.clone() as u8;
                        let first = file_events.insert((
                            parent_process_id,
                            generation,
                            kind,
                            path.to_string(),
                        ));
                        if first {
                            self.insert_trace_row(
                                &path,
                                parent_process_id.into(),
                                generation.into(),
                                kind,
                                child_cnt.into(),
                            )?;
                        }
                        if let Some(path_id) = self.path_ids.get(path.as_ref()) {
                            let key = (parent_process_id, generation, *path_id);
                            match event_type {
                                EventType::ExclusiveCreate => {
                                    // A prior write or a lossy path cannot prove an exclusive lifetime.
                                    let prior_write =
                                        [EventType::Write, EventType::CreateOrOverwrite]
                                            .into_iter()
                                            .any(|write| {
                                                file_events.contains(&(
                                                    parent_process_id,
                                                    generation,
                                                    write as u8,
                                                    path.to_string(),
                                                ))
                                            });
                                    if first
                                        && !prior_write
                                        && evt_header.get_path().to_str().is_some()
                                    {
                                        self.exclusive_files.insert(key, false);
                                    } else {
                                        self.exclusive_files.remove(&key);
                                    }
                                }
                                EventType::ExclusiveUnlink => {
                                    if evt_header.get_path().to_str().is_some() {
                                        if let Some(unlinked) = self.exclusive_files.get_mut(&key) {
                                            *unlinked = true;
                                        }
                                    }
                                }
                                EventType::Write | EventType::CreateOrOverwrite => {
                                    // Inspect repeats too: the deduplicated trace rows lose this order.
                                    if self.exclusive_files.get(&key) == Some(&true) {
                                        self.exclusive_files.remove(&key);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

// Then use this function like this:

fn listen_to_processes(
    conn: &mut TupConnection,
    mut io_conn: TupConnection,
    root: &Path,
    mut stop_trace: impl FnMut() -> Result<()>,
    poisoned: PoisonedState,
    mut proc_receivers: ProcReceivers,
    term_progress: &TermProgress,
) -> Result<()> {
    let mut rule_generations = HashMap::new();

    let mut rules_to_verify = RulesToVerify::default();
    let mut io_conn = IoConn::new(&mut io_conn)?;
    let mut children = std::collections::BTreeSet::new();
    let profile = std::env::var("TUPORC_TRACE_STATS").as_deref() == Ok("1");
    let mut last_sample = Instant::now();
    let mut previous_events = 0;
    let mut drain_start = None;
    let mut events_before_drain = 0;
    let mut trace_stopped = false;
    loop {
        proc_receivers.process_sel(
            &mut rules_to_verify,
            root,
            &mut rule_generations,
            &mut io_conn,
            &mut children,
        )?;
        thread::sleep(std::time::Duration::from_millis(100));
        if profile && last_sample.elapsed() >= Duration::from_secs(10) {
            let now = Instant::now();
            let rate = (io_conn.raw_events - previous_events) as f64
                / now.duration_since(last_sample).as_secs_f64();
            term_progress.println(format!(
                "I/O sample: queued={} sampled_peak={} events/s={rate:.0} raw_total={} file_rows_total={} pending_rules={}",
                proc_receivers.trace_receiver.len(), io_conn.sampled_peak, io_conn.raw_events,
                io_conn.file_rows, rules_to_verify.to_verify.len(),
            ));
            previous_events = io_conn.raw_events;
            last_sample = now;
        }
        // Fail-fast stops scheduling, but successful commands still need their complete trace.
        if !trace_stopped && proc_receivers.commands_finished() {
            term_progress.println("Commands finished. Draining the file I/O trace...");
            term_progress.set_message("Draining file I/O");
            if profile {
                term_progress.println(format!(
                    "I/O drain start: queued={} pending_rules={}",
                    proc_receivers.trace_receiver.len(),
                    rules_to_verify.to_verify.len()
                ));
                events_before_drain = io_conn.raw_events;
                drain_start = Some(Instant::now());
            }
            let stopped = stop_trace();
            // Commit timings independently of verification, including failed commands.
            let tx = conn.deferred_transaction()?;
            for (id, elapsed) in rules_to_verify.timings.drain(..) {
                tupdb::db::record_rule_timing(&tx, id, elapsed)?;
            }
            tx.commit()?;
            stopped?;
            trace_stopped = true;
        }
        if trace_stopped && !proc_receivers.end_trace {
            term_progress.set_message(format!(
                "Draining file I/O ({} events queued)",
                proc_receivers.trace_receiver.len()
            ));
        }
        // Process exit can arrive before buffered file events.
        if trace_stopped && proc_receivers.end_trace {
            let pending = rules_to_verify.to_verify.len();
            let mut verification_time = Duration::ZERO;
            let mut verification_timings = profile.then(VerificationTimings::default);
            let mut save_time = Duration::ZERO;
            let mut saved = 0;
            if let Some(start) = drain_start {
                term_progress.println(format!(
                    "I/O drain finished: seconds={:.3} drained_events={} raw_total={} file_rows_total={} sampled_peak={}",
                    start.elapsed().as_secs_f64(), io_conn.raw_events - events_before_drain,
                    io_conn.raw_events, io_conn.file_rows, io_conn.sampled_peak,
                ));
            }
            term_progress.set_message("Verifying rule file I/O");
            const LINK_BATCH_RULES: usize = 128;
            let mut state = VerificationState::default();
            io_conn.index_readers(&rules_to_verify.to_verify, &rule_generations)?;
            for rules in std::mem::take(&mut rules_to_verify.to_verify).chunks(LINK_BATCH_RULES) {
                let started = profile.then(Instant::now);
                let mut batch = time_verification(
                    verification_timings
                        .as_mut()
                        .map(|timings| &mut timings.link_updates),
                    || conn.deferred_transaction(),
                )
                .wrap_err("Could not start an observed-dependency batch")?;
                let mut verified = Vec::with_capacity(rules.len());
                for (child_id, rule_id, rule_name) in rules {
                    let generation = rule_generations.get(child_id).copied();
                    let node = ProcessIOChecker {
                        conn: batch.connection(),
                    }
                    .fetch_node_by_id(*rule_id)?;
                    match verify_node_io(
                        *child_id,
                        generation,
                        &node,
                        rule_name,
                        &io_conn,
                        &mut batch,
                        &mut state,
                        verification_timings.as_mut(),
                    )? {
                        Ok(()) => verified.push((*rule_id, rule_name)),
                        Err(error) => {
                            let directory = batch
                                .connection()
                                .fetch_dirpath(node.get_dir())
                                .wrap_err_with(|| {
                                    format!("Could not find working directory for rule {rule_id}")
                                })?;
                            poisoned.record_rule_failure(
                                term_progress,
                                rule_name,
                                &format!(
                                    "\nWorking directory: {}\nCommand exited successfully. Tuporc could not verify file I/O for rule {rule_id}, process {child_id}.\n{error:#}",
                                    directory.display()
                                ),
                            );
                        }
                    }
                }
                time_verification(
                    verification_timings
                        .as_mut()
                        .map(|timings| &mut timings.link_updates),
                    || batch.commit(),
                )
                .wrap_err("Could not commit an observed-dependency batch")?;
                if let Some(started) = started {
                    verification_time += started.elapsed();
                }

                for (rule_id, rule_name) in verified {
                    let started = profile.then(Instant::now);
                    ProcessIOChecker::mark_rule_succeeded(conn, rule_id, root).wrap_err_with(
                        || format!("Could not mark rule {rule_id} ({rule_name}) as succeeded"),
                    )?;
                    if let Some(started) = started {
                        save_time += started.elapsed();
                        saved += 1;
                    }
                }
            }
            // Readers can succeed before or after the writer, even in another batch.
            // Requeue them only after the last success has cleared its modify flag.
            if !state.retry_readers.is_empty() {
                let tx = conn.deferred_transaction()?;
                for (id, kind) in state.retry_readers {
                    tx.mark_modified(id, &kind)?;
                }
                tx.mark_rules_with_changed_io()?;
                tx.commit()?;
            }
            if let Some(timings) = verification_timings {
                let observed_dependency_db = timings.path_lookups + timings.link_updates;
                let dependency_checks =
                    verification_time.saturating_sub(timings.trace_reads + observed_dependency_db);
                term_progress.println(format!(
                    "I/O verification: seconds={:.3} rules={pending}",
                    verification_time.as_secs_f64(),
                ));
                term_progress.println(format!(
                    "I/O verification breakdown: trace_reads_seconds={:.3} dependency_checks_seconds={:.3} observed_dependency_db_seconds={:.3}",
                    timings.trace_reads.as_secs_f64(),
                    dependency_checks.as_secs_f64(),
                    observed_dependency_db.as_secs_f64(),
                ));
                term_progress.println(format!(
                    "I/O observed-dependency DB breakdown: path_lookups_seconds={:.3} link_updates_seconds={:.3}",
                    timings.path_lookups.as_secs_f64(),
                    timings.link_updates.as_secs_f64(),
                ));
                term_progress.println(format!(
                    "I/O observed links: insert_attempts={} rows_inserted={}",
                    timings.link_insert_attempts, timings.link_rows_inserted,
                ));
                term_progress.println(format!(
                    "I/O save: seconds={:.3} rules={saved}",
                    save_time.as_secs_f64(),
                ));
            }
        }
        if proc_receivers.is_empty() {
            break;
        }
        yield_now();
    }
    Ok(())
}

#[derive(Default)]
struct VerificationTimings {
    trace_reads: Duration,
    path_lookups: Duration,
    link_updates: Duration,
    link_insert_attempts: u64,
    link_rows_inserted: u64,
}

fn time_verification<T>(elapsed: Option<&mut Duration>, operation: impl FnOnce() -> T) -> T {
    let Some(elapsed) = elapsed else {
        return operation();
    };
    let started = Instant::now();
    let result = operation();
    *elapsed += started.elapsed();
    result
}

fn verify_node_io(
    ch_id: u32,
    generation: Option<u32>,
    node: &Node,
    node_name: &str,
    io_conn: &IoConn,
    batch: &mut TupTransaction<'_>,
    state: &mut VerificationState,
    mut timings: Option<&mut VerificationTimings>,
) -> Result<Result<()>> {
    // A failed rule rolls back only its own observed links.
    let links = time_verification(
        timings
            .as_deref_mut()
            .map(|timings| &mut timings.link_updates),
        || batch.savepoint(),
    )
    .wrap_err("Could not start a rule's observed-dependency savepoint")?;
    let mut checker = ProcessIOChecker {
        conn: links.connection(),
    };
    let result = check_node_io(
        ch_id,
        generation,
        node,
        node_name,
        io_conn,
        &mut checker,
        state,
        timings.as_deref_mut(),
    );
    time_verification(timings.map(|timings| &mut timings.link_updates), || {
        if result.is_ok() {
            links.commit()
        } else {
            links.rollback()
        }
    })
    .wrap_err("Could not finish a rule's observed-dependency savepoint")?;
    Ok(result)
}

fn check_node_io(
    ch_id: u32,
    generation: Option<u32>,
    node: &Node,
    node_name: &str,
    io_conn: &IoConn,
    process_checker: &mut ProcessIOChecker,
    state: &mut VerificationState,
    mut timings: Option<&mut VerificationTimings>,
) -> Result<()> {
    let mut io_vec = time_verification(
        timings
            .as_deref_mut()
            .map(|timings| &mut timings.trace_reads),
        || io_conn.fetch_io(ch_id, generation),
    )?;
    let node_id = node.get_id();
    let outs = process_checker
        .fetch_outputs(node_id as _)
        .wrap_err("Could not load declared outputs")?;
    let flags = process_checker
        .fetch_flags(node_id as _)
        .wrap_err("Could not load rule flags")?;
    let verify_output_presence = node.get_type() == &RowType::Rule
        && flags.contains(tupparser::OUTPUT_PRESENCE_FLAG)
        && outs.iter().any(Node::is_file);
    if io_vec.is_empty() {
        if verify_output_presence {
            return Ok(());
        }
        let coverage = match generation {
            Some(generation) => format!(
                "The trace saw the rule process (generation {generation}) but captured no workspace file operations."
            ),
            None => "The trace contains no matching rule process start for this PID.".to_owned(),
        };
        let mut message = format!(
            "No workspace file I/O was recorded for process {ch_id} after the trace was drained. {coverage}"
        );
        let mut declared_outputs = outs
            .iter()
            .filter(|output| output.get_type() != &Excluded)
            .peekable();
        if declared_outputs.peek().is_some() {
            message.push_str("\nDeclared outputs:");
            for output in declared_outputs {
                message.push_str("\n  ");
                message.push_str(output.get_name());
                let state =
                    match std::fs::metadata(output.get_name()).map(|metadata| metadata.is_file()) {
                        Ok(true) => " (exists on disk)",
                        Ok(false) => " (not a file on disk)",
                        Err(ref error) if error.kind() == std::io::ErrorKind::NotFound => {
                            " (missing on disk)"
                        }
                        Err(_) => "",
                    };
                message.push_str(state);
            }
        }
        return Err(eyre!(message));
    };
    // A shared Windows PDB server can outlive the build rule that started it.
    // Its I/O cannot be attributed to that rule. Install copies have normal I/O.
    let build_on_windows = cfg!(windows) && !flags.contains(tupparser::INSTALL_FLAG);
    let ignore_pdb = |path: &str| {
        build_on_windows
            && Path::new(path)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(std::ffi::OsStr::new("pdb")))
    };
    io_vec.retain(|trace| !ignore_pdb(&trace.path));
    let unwritten_outputs = if node.get_type() == &RowType::Rule && !verify_output_presence {
        outs.iter()
            .filter(|out| {
                out.get_type() != &Excluded
                    && !ignore_pdb(out.get_name())
                    && !io_vec.iter().any(|trace| {
                        same_workspace_path(&trace.path, out.get_name())
                            && (trace.kind == EventType::Write as u8
                                || trace.kind == EventType::ExclusiveCreate as u8
                                || (trace.kind == EventType::CreateOrOverwrite as u8
                                    && Path::new(out.get_name()).is_file()))
                    })
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let writes = io_vec.iter().filter(|event| is_write(event.kind));
    let written: HashSet<_> = writes
        .clone()
        .map(|event| workspace_path(&event.path))
        .collect();
    process_checker
        .conn
        .prepare_cached("DELETE FROM ObservedOutput WHERE rule_id = ?1")?
        .execute([node_id])?;
    let inps = process_checker
        .conn
        .rule_inputs_with_origin(node_id)
        .wrap_err("Could not load rule inputs")?;
    let mut linked_paths = HashSet::new();
    let mut linked_inputs = HashSet::new();
    let mut declared_inputs = HashSet::new();
    for (input, observed) in &inps {
        if *observed
            && (ignore_pdb(input.get_name())
                || output_matches_declared(&outs, input.get_name())
                || written.contains(workspace_path(input.get_name())))
        {
            time_verification(
                timings
                    .as_deref_mut()
                    .map(|timings| &mut timings.link_updates),
                || {
                    process_checker
                        .conn
                        .delete_observed_link(input.get_id(), node_id)
                },
            )?;
        } else if input.is_file() {
            if !observed {
                declared_inputs.insert(workspace_path(input.get_name()));
            }
            linked_paths.insert(workspace_path(input.get_name()));
            linked_inputs.insert(input.get_id());
        }
    }
    let mut observed_inputs = flags.contains('*').then(HashSet::new);
    let mut processed_io = HashSet::new();
    // Observed links can change during verification. Only declared links establish ordering.
    let mut order = ReaderOrder {
        db: &process_checker.conn,
        reader: node_id,
        prerequisites: None,
    };
    let path_nodes = &mut state.path_nodes;
    let mut write_error = None;
    // Find every affected reader before an input error can end verification.
    let inputs = io_vec.iter().filter(|event| is_input_access(event.kind));
    for trace in writes.chain(inputs) {
        let file_node = &trace.path;
        let ty = trace.kind;
        if !processed_io.insert((trace.path_id, ty)) {
            continue;
        }
        if is_input_access(ty) {
            if write_error.is_some() {
                break;
            }
            let path = workspace_path(file_node);
            if ty != EventType::Open as u8 {
                check_observed_input_order(order.db, node_id, node_name, file_node, |writer| {
                    order.ordered_after(writer)
                })?;
                if !declared_inputs.contains(path) {
                    if let Some((id, RowType::GenF)) =
                        process_checker.traced_file(trace, path_nodes, timings.as_deref_mut())?
                    {
                        process_checker
                            .check_generated_input(&mut order, node_name, id, file_node)?;
                    }
                }
            }
            if let Some(inputs) = &mut observed_inputs {
                inputs.insert(path);
            }
            if linked_paths.contains(path)
                || written.contains(path)
                || output_matches_declared(&outs, file_node)
            {
                continue;
            }
            process_checker
                .record_observed_input(
                    node,
                    trace,
                    path_nodes,
                    &mut linked_inputs,
                    timings.as_deref_mut(),
                )
                .wrap_err_with(|| format!("Could not record the observed input {file_node}"))?;
        } else {
            // Tasks do not declare outputs. Any observed write from a Task is ignored
            if node.get_type() == &RowType::Task {
                //link_output_to_task(node_id, process_checker, file_node)?;
                continue;
            }
            // Check the directory entry itself without exempting files inside it.
            if outs.iter().any(|out| {
                out.get_type() == &RowType::GenF && same_workspace_path(out.get_name(), file_node)
            }) || Path::new(file_node)
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.is_dir())
            {
                continue;
            }
            let excluded = output_matches_declared(&outs, file_node);
            let file = process_checker.traced_file(trace, path_nodes, timings.as_deref_mut())?;
            if excluded || !matches!(file, Some((_, RowType::GenF))) {
                let readers = io_conn
                    .readers
                    .get(&trace.path_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let file_id = file.map(|(id, _)| id);
                let unordered = process_checker.unordered_readers(file_id, node_id, readers)?;
                if let Some(reader) = unordered.first() {
                    // Preserve the first diagnostic, but check all writes for stale readers.
                    state
                        .retry_readers
                        .extend(unordered.iter().map(|r| (r.get_id(), *r.get_type())));
                    if write_error.is_none() {
                        let kind = if excluded { "excluded" } else { "plain" };
                        write_error = Some(eyre!(
                            "Missing dependency: rule {node_id} ({node_name}) wrote the {kind} file {file_node}, \
                             which is an input to rule {} ({}). \
                             Declare the output. {}",
                            reader.get_id(),
                            rule_label(reader),
                            dependency_hint(&process_checker.conn, node_id, reader.get_id())?
                        ));
                    }
                    continue;
                }
            }
            // Only waive an undeclared output after a proven create/unlink pair.
            // Keep checks for declared files, other readers and surviving paths.
            if file.is_none()
                && generation.is_some_and(|gen| {
                    io_conn.exclusive_files.get(&(ch_id, gen, trace.path_id)) == Some(&true)
                })
                && Path::new(file_node)
                    .symlink_metadata()
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                continue;
            }
            if excluded {
                process_checker
                    .conn
                    .prepare_cached(
                        "INSERT OR IGNORE INTO ObservedOutput (rule_id, path) VALUES (?1, ?2)",
                    )?
                    .execute((node_id, output_key(file_node)))?;
                continue;
            }
            if ty == EventType::CreateOrOverwrite as u8 {
                continue;
            }
            write_error.get_or_insert_with(|| {
                eyre!("File {file_node} being written was not an output to rule {node_name}")
            });
        }
    }
    if let Some(error) = write_error {
        return Err(error);
    }
    if let Some(observed_inputs) = observed_inputs {
        for (inp, _) in &inps {
            let path = inp.get_name();
            if !ignore_pdb(path) && !observed_inputs.contains(workspace_path(path)) {
                crate::build_log::stderr(format_args!(
                    "Proc:{ch_id} file {path} was not read by rule {node_name}"
                ));
            }
        }
    }
    for output in unwritten_outputs {
        let path = output.get_name();
        if io_vec.iter().any(|trace| {
            trace.kind == EventType::MapFile as u8 && same_workspace_path(&trace.path, path)
        }) {
            crate::build_log::stderr(format_args!(
                "Proc:{ch_id} Rule {node_name} mapped {path}, but no write was recorded"
            ));
        } else {
            crate::build_log::stderr(format_args!(
                "Proc:{ch_id} No write was recorded for {path} by rule {node_name}"
            ));
        }
    }
    Ok(())
}

fn workspace_path(name: &str) -> &Path {
    let path = Path::new(name);
    path.strip_prefix(".").unwrap_or(path)
}

fn same_workspace_path(left: &str, right: &str) -> bool {
    workspace_path(left) == workspace_path(right)
}

fn is_input_access(event_type: u8) -> bool {
    event_type == EventType::Read as u8
        || event_type == EventType::Open as u8
        || event_type == EventType::MapFile as u8
}

fn is_write(kind: u8) -> bool {
    kind == EventType::Write as u8
        || kind == EventType::CreateOrOverwrite as u8
        || kind == EventType::ExclusiveCreate as u8
}

fn output_matches_declared(outs: &[Node], file_node_name: &str) -> bool {
    for out in outs.iter() {
        if out.get_type().eq(&Excluded) {
            let path = file_node_name.replace('\\', "/");
            let path = path.strip_prefix("./").unwrap_or(&path);
            if Regex::new(out.get_name()).is_ok_and(|regex| regex.is_match(path)) {
                return true;
            }
            continue;
        }
        if same_workspace_path(out.get_name(), file_node_name) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod execution_progress_tests {
    use super::*;
    use tupdb::deletes::LibSqlDeletes;

    #[test]
    fn rule_eta_adapts_the_previous_mean_to_the_current_rules() -> Result<()> {
        let db = rusqlite::Connection::open_in_memory()?;
        assert_eq!(tupdb::db::reset_build_timings(&db, 4)?, None);
        tupdb::db::record_rule_timing(&db, 1, Duration::from_secs(2))?;
        tupdb::db::record_rule_timing(&db, 2, Duration::from_secs(6))?;
        let mean = tupdb::db::reset_build_timings(&db, 2)?.unwrap();
        assert_eq!(mean, Duration::from_secs(4));
        assert_eq!(tupdb::db::reset_build_timings(&db, 2)?, None);

        let mut progress = RuleBatchProgress {
            end: 4,
            size: 4,
            later_waves: 1,
            ..Default::default()
        };
        assert_eq!(progress.eta(2, 0), None);
        progress.record_elapsed(mean);
        assert_eq!(progress.eta(2, 0), Some(Duration::from_secs(12)));
        progress.record_elapsed(Duration::from_secs(12));
        assert_eq!(progress.eta(2, 1), Some(Duration::from_secs(20)));
        progress.record_elapsed(Duration::from_secs(8));
        assert_eq!(progress.eta(2, 2), Some(Duration::from_secs(16)));
        assert_eq!(progress.eta(2, 4), Some(Duration::from_secs(8)));
        progress.end = 5;
        progress.size = 1;
        progress.later_waves = 0;
        assert_eq!(progress.eta(2, 4), Some(Duration::from_secs(8)));
        assert_eq!(progress.eta(2, 5), Some(Duration::ZERO));
        Ok(())
    }

    fn verify_test_node_io(
        pid: u32,
        generation: Option<u32>,
        rule: &Node,
        name: &str,
        io: &IoConn,
        conn: &mut TupConnection,
    ) -> Result<()> {
        conn.execute_batch(VERIFIED_OUTPUT_SCHEMA)?;
        let mut batch = conn.deferred_transaction()?;
        let result = verify_node_io(
            pid,
            generation,
            rule,
            name,
            io,
            &mut batch,
            &mut VerificationState::default(),
            None,
        )?;
        batch.commit()?;
        result
    }

    #[test]
    fn reader_reuses_transitive_declared_prerequisites() -> Result<()> {
        let db = rusqlite::Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE LiveNode (id INTEGER PRIMARY KEY, flags TEXT);
             INSERT INTO LiveNode VALUES (1, ''), (2, ''), (3, ''), (4, ''),
                 (5, ''), (6, 'i'), (7, 'i'), (8, ''), (9, '');
             CREATE TABLE LiveNormalLink (
                 from_id INTEGER, to_id INTEGER, to_type INTEGER, srcid INTEGER
             );
             INSERT INTO LiveNormalLink VALUES (1, 8, 4, 10), (2, 9, 4, 10),
                 (8, 3, 6, 10), (9, 3, 6, 10), (3, 4, 1, 10), (5, 4, 1, NULL);",
        )?;

        let mut build = ReaderOrder {
            db: &db,
            reader: 4,
            prerequisites: None,
        };
        assert!(build.ordered_after(1)?);
        assert_eq!(build.prerequisites, Some(HashSet::from([1, 2, 3, 4, 8, 9])));
        assert!(build.ordered_after(2)?);
        assert!(!build.ordered_after(5)?);
        assert!(!build.ordered_after(6)?);
        assert!(ordered_before(&db, 2, 4)?);
        assert!(!ordered_before(&db, 5, 4)?);

        let mut install = ReaderOrder {
            db: &db,
            reader: 6,
            prerequisites: None,
        };
        assert!(install.ordered_after(5)?);
        assert!(!install.ordered_after(7)?);
        Ok(())
    }

    #[test]
    fn install_waits_for_all_build_rules_and_skips_failed_builds() {
        let mut dag = BuildGraph::default();
        // Build 1 produces file 2 for install 3. Build 4 is independent.
        dag.add_edge(1, 2);
        dag.add_edge(2, 3);
        dag.sort().unwrap();
        let rule = |id, flags: &str| {
            Node::new_rule(id, 1, format!("rule {id}"), String::new(), flags.into(), 1)
        };
        let rules = || vec![rule(3, "pi"), rule(1, ""), rule(4, "p")];
        let mut calls = Vec::new();
        execute_rule_phases(rules(), &dag, |phase, batch| {
            calls.push((phase, batch.iter().map(Node::get_id).collect::<Vec<_>>()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            calls,
            [
                (RulePhase::Build, vec![1, 4]),
                (RulePhase::Install, vec![3])
            ]
        );

        let error = execute_rule_phases(rules(), &dag, |phase, _| {
            assert_eq!(phase, RulePhase::Build);
            Err(eyre!("verification failed"))
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "verification failed");

        let error = execute_rule_phases(vec![rule(3, "i")], &dag, |phase, _| {
            assert_eq!(phase, RulePhase::Install);
            Err(eyre!("install failed"))
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "install failed");

        let error = execute_rule_phases(vec![rule(1, "i"), rule(3, "")], &dag, |_, _| {
            panic!("invalid dependency should fail before any rules run")
        })
        .unwrap_err();
        assert!(error.to_string().contains("depends on install rule"));
    }

    #[test]
    fn directory_targets_include_rules_at_every_depth() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let conn = pool.get().unwrap();
        conn.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.'), (2, './app'), (3, './app/module'),
                 (4, './app/module/detail'), (5, './app/module/detail/deep'), (6, './app-other');
             CREATE TABLE NodeType (type_index INTEGER, type TEXT);
             INSERT INTO NodeType VALUES (1, 'Rule'), (2, 'Dir');
             CREATE TABLE LiveNode (id INTEGER, dir INTEGER, name TEXT, type INTEGER);
             INSERT INTO LiveNode VALUES (2, 1, 'app', 2), (3, 2, 'module', 2),
                 (4, 3, 'detail', 2), (5, 4, 'deep', 2), (6, 1, 'app-other', 2),
                 (7, 3, 'build module', 1), (8, 5, 'build deep', 1),
                 (9, 6, 'build sibling', 1), (10, 1, 'build root', 1);",
        )
        .unwrap();

        let root = std::env::current_dir().unwrap();
        assert_eq!(
            get_target_ids(&conn, &root, &["app".into()]).unwrap(),
            HashSet::from([7, 8])
        );
        assert_eq!(
            get_target_ids(&conn, &root, &["app".into(), "app/module".into()]).unwrap(),
            HashSet::from([7, 8])
        );
        assert_eq!(
            get_target_ids(&conn, &root, &[".".into()]).unwrap(),
            HashSet::from([7, 8, 9, 10])
        );
    }

    fn uses_powershell() -> bool {
        let shell = tupcompat::shell("");
        Path::new(shell.get_program())
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| {
                stem.eq_ignore_ascii_case("powershell") || stem.eq_ignore_ascii_case("pwsh")
            })
    }

    fn run_rule(
        command: &str,
        display: &str,
        verbose: bool,
    ) -> (PoisonedState, TermProgress, CompletedRule) {
        run_rule_in_dir(command, display, verbose, Path::new("."))
    }

    fn run_rule_in_dir(
        command: &str,
        display: &str,
        verbose: bool,
        directory: &Path,
    ) -> (PoisonedState, TermProgress, CompletedRule) {
        let rule = Node::new_rule(
            1,
            1,
            command.to_owned(),
            display.to_owned(),
            String::new(),
            1,
        );
        let progress = TermProgress::new("test");
        progress.set_rule_execution_len(1, indicatif::ProgressState::eta);
        let poisoned = PoisonedState::new(false);
        let (sender, _receiver) = crossbeam::channel::unbounded();
        let env = ExportedEnv::new();
        let child =
            execute_rule(&rule, &env, directory, Some(&sender), Vec::new(), verbose).unwrap();
        let batch_progress = Mutex::new(RuleBatchProgress::default());
        let completed = wait_for_children(
            poisoned.clone(),
            child,
            &progress,
            &batch_progress,
            &Duration::from_secs(30),
        );
        assert_eq!(
            batch_progress.lock().timing_samples,
            usize::from(completed.succeeded)
        );
        (poisoned, progress, completed)
    }

    #[test]
    fn rule_process_receives_exported_values() -> Result<()> {
        let command = if uses_powershell() {
            "if ($env:TUP_RULE_TEST -ne 'two words') { exit 1 }"
        } else {
            "test \"$TUP_RULE_TEST\" = 'two words'"
        };
        let rule = Node::new_rule(1, 1, command.into(), String::new(), String::new(), 1);
        let env = ExportedEnv::from([("TUP_RULE_TEST".into(), Some("two words".into()))]);
        let (sender, _receiver) = crossbeam::channel::unbounded();
        let child = execute_rule(
            &rule,
            &env,
            Path::new("."),
            Some(&sender),
            Vec::new(),
            false,
        )?;
        assert!(child.lock().child.wait()?.success());
        Ok(())
    }

    #[test]
    fn successful_rule_advances_overall_progress() {
        let (poisoned, progress, completed) = run_rule("echo rule-output", "compile", false);
        assert!(completed.succeeded);
        assert_eq!(completed.id, 1);
        assert!(!completed.elapsed.is_zero());
        assert_eq!(progress.get_main().position(), 1);
        assert!(poisoned.take_errors().is_none());
    }

    #[test]
    fn collects_stderr_and_msvc_stdout_diagnostics_from_a_successful_rule() {
        let command = if uses_powershell() {
            concat!(
                "Write-Output 'sample.cpp'; ",
                "Write-Output 'sample.h(36): warning C4251: DLL interface'; ",
                "Write-Output 'memory(3347): note: see declaration'; ",
                "Write-Output 'ordinary output'; ",
                "[Console]::Error.WriteLine('stderr warning')"
            )
        } else {
            concat!(
                "echo sample.cpp; ",
                "echo 'sample.h(36): warning C4251: DLL interface'; ",
                "echo 'memory(3347): note: see declaration'; ",
                "echo 'ordinary output'; ",
                "echo 'stderr warning' >&2"
            )
        };
        let (poisoned, progress, completed) = run_rule(command, "sample.cpp", false);
        assert!(completed.succeeded);
        assert!(poisoned.take_errors().is_none());
        let diagnostics = poisoned.diagnostics.lock();
        assert_eq!(diagnostics.len(), 1);
        let text = console::strip_ansi_codes(&diagnostics[0]).into_owned();
        drop(diagnostics);
        assert!(text.starts_with(concat!(
            "sample.cpp:\n",
            "Working directory: .\n",
            "sample.h(36): warning C4251: DLL interface\n",
            "memory(3347): note: see declaration\n"
        )));
        assert!(text.ends_with("\nstderr warning"));
        assert!(!text.contains("ordinary output"));
        poisoned.finish_execution(&progress).unwrap();
        assert!(poisoned.diagnostics.lock().is_empty());
    }

    #[test]
    fn diagnostics_use_the_rule_working_directory() {
        let directory = tempfile::tempdir().unwrap();
        for failed in [false, true] {
            let command = match (uses_powershell(), failed) {
                (true, false) => "[Console]::Error.WriteLine('warning: test')",
                (true, true) => "[Console]::Error.WriteLine('error: test'); exit 1",
                (false, false) => "echo 'warning: test' >&2",
                (false, true) => "echo 'error: test' >&2; exit 1",
            };
            let (poisoned, _, completed) =
                run_rule_in_dir(command, "compile", false, directory.path());
            assert_eq!(completed.succeeded, !failed);
            let diagnostics = poisoned.diagnostics.lock();
            let text = console::strip_ansi_codes(&diagnostics[0]);
            assert!(
                text.starts_with(&format!(
                    "compile:\nWorking directory: {}\n",
                    directory.path().display()
                )),
                "{text}"
            );
        }
    }

    #[test]
    fn colors_warnings_separately_from_errors_and_notes_on_a_failed_rule() {
        let text = concat!(
            "sample.h(36): warning C4251: DLL interface\n",
            "warning[unused_imports]: unused import\n",
            "LINK : fatal error LNK1181: cannot open input file\n",
            "memory(3347): note: see declaration"
        );
        let style = console::Style::new().for_stderr();
        let colored = color_rule_diagnostics(text, style.clone().force_styling(true), true);
        assert_eq!(
            colored,
            concat!(
                "\x1b[33msample.h(36): warning C4251: DLL interface\x1b[0m\n",
                "\x1b[33mwarning[unused_imports]: unused import\x1b[0m\n",
                "\x1b[31mLINK : fatal error LNK1181: cannot open input file\x1b[0m\n",
                "memory(3347): note: see declaration"
            )
        );
        assert_eq!(
            color_rule_diagnostics(text, style.force_styling(false), true),
            text
        );
    }

    #[test]
    fn recognizes_a_compiler_filename_echo_and_keeps_diagnostics() {
        let label = "hwEDIItemDataHM.cxx";
        assert_eq!(
            strip_filename_echo("hwEDIItemDataHM.cxx\n", label),
            Some("")
        );
        assert_eq!(
            strip_filename_echo("hwEDIItemDataHM.cxx\ncompiler warning\n", label),
            Some("compiler warning\n")
        );
        assert_eq!(strip_filename_echo("other.cxx\n", label), None);
        assert_eq!(strip_filename_echo("compile\n", "compile"), None);
    }

    #[test]
    fn drains_large_stdout_and_stderr_without_blocking() {
        let command = if uses_powershell() {
            "for ($i = 0; $i -lt 4000; $i++) { \
                [Console]::Out.WriteLine('0123456789012345678901234567890123456789'); \
                [Console]::Error.WriteLine('0123456789012345678901234567890123456789') }"
        } else {
            "i=0; while [ $i -lt 4000 ]; do \
                echo 0123456789012345678901234567890123456789; \
                echo 0123456789012345678901234567890123456789 >&2; \
                i=$((i + 1)); done"
        };
        let (poisoned, progress, completed) = run_rule(command, "large output", false);
        assert!(completed.succeeded);
        assert_eq!(progress.get_main().position(), 1);
        assert!(poisoned.take_errors().is_none());
        let diagnostics = poisoned.diagnostics.lock();
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(
            diagnostics[0]
                .lines()
                .filter(|line| *line == "0123456789012345678901234567890123456789")
                .count(),
            4000
        );
    }

    #[test]
    fn failed_rule_uses_display_text_and_only_adds_the_command_in_verbose_mode() {
        let command = if uses_powershell() {
            "[Console]::Error.WriteLine('diagnostic'); exit 7"
        } else {
            "echo diagnostic >&2; exit 7"
        };
        for verbose in [false, true] {
            let (poisoned, progress, completed) = run_rule(command, "compile", verbose);
            assert!(!completed.succeeded);
            assert_eq!(progress.get_main().position(), 1);
            let error = poisoned
                .finish_execution(&progress)
                .unwrap_err()
                .to_string();
            let error = console::strip_ansi_codes(&error);
            assert!(error.contains("compile Fail"), "{error}");
            assert!(
                error.contains("Rule diagnostics:\n\ncompile:\nWorking directory: .\n"),
                "{error}"
            );
            assert!(error.ends_with("\ndiagnostic"), "{error}");
            assert!(
                error.contains("exited with") && error.contains(": 7\n"),
                "{error}"
            );
            assert_eq!(error.contains(command), verbose, "{error}");
        }
    }

    #[test]
    fn timeout_reports_a_short_command_preview_when_display_text_is_missing() {
        let command = if uses_powershell() {
            "while ($true) {} # a command long enough to be truncated"
        } else {
            "while :; do :; done # a command long enough to be truncated"
        };
        let rule = Node::new_rule(1, 1, command.to_owned(), String::new(), String::new(), 1);
        let progress = TermProgress::new("test");
        progress.set_rule_execution_len(1, indicatif::ProgressState::eta);
        let poisoned = PoisonedState::new(false);
        let (sender, _receiver) = crossbeam::channel::unbounded();
        let env = ExportedEnv::new();
        let child = execute_rule(
            &rule,
            &env,
            Path::new("."),
            Some(&sender),
            Vec::new(),
            false,
        )
        .unwrap();
        let batch_progress = Mutex::new(RuleBatchProgress::default());
        let completed = wait_for_children(
            poisoned.clone(),
            child,
            &progress,
            &batch_progress,
            &Duration::from_millis(50),
        );
        assert!(!completed.succeeded);
        assert_eq!(batch_progress.lock().timing_samples, 0);
        assert!(completed.elapsed >= Duration::from_millis(50));
        assert_eq!(progress.get_main().position(), 1);
        let error = poisoned.take_errors().unwrap().to_string();
        assert!(error.contains("timed out"));
        assert!(error.contains("while ... to be truncated Fail"));
        assert!(!error.contains(command));
    }

    #[test]
    fn cyclic_observations_are_discarded_but_declared_cycles_fail() {
        let pool = TupConnectionPool::new(":memory:", 1);
        pool.get()
            .unwrap()
            .execute_batch(
                "CREATE TABLE Node (id INTEGER PRIMARY KEY, type INTEGER NOT NULL);
             INSERT INTO Node VALUES (1, 1), (2, 4), (3, 6), (4, 10), (5, 0), (8, 0);
             CREATE TABLE NormalLink (
                from_id INTEGER, to_id INTEGER, is_sticky INTEGER, to_type INTEGER, srcid INTEGER
             );
             CREATE INDEX NormalLinkDstIdx ON NormalLink(to_id);
             CREATE VIEW LiveNormalLink AS SELECT * FROM NormalLink ORDER BY rowid;
             INSERT INTO NormalLink VALUES (1, 2, 1, 4, 99), (3, 4, 1, 4, 99),
                                           (2, 3, 0, 1, 99), (5, 3, 0, 1, NULL),
                                           (8, 3, 0, 1, NULL);",
            )
            .unwrap();

        let progress = TermProgress::new("test");
        let graph = prepare_for_execution(pool.clone(), &progress, &Default::default()).unwrap();
        assert!(graph.descendants(1).any(|id| id == 4));
        assert_eq!(graph.descendants(5).count(), 0);

        let mut plan = crate::install::Plan::default();
        plan.edges.push((1, 5));
        let graph = prepare_for_execution(pool.clone(), &progress, &plan).unwrap();
        assert!(graph.descendants(5).any(|id| id == 3));
        assert_eq!(graph.descendants(8).count(), 0);

        pool.get()
            .unwrap()
            .execute_batch(
                "INSERT INTO NormalLink VALUES (4, 1, 0, 1, NULL),
                                           (6, 7, 0, 1, NULL), (7, 6, 0, 1, NULL);",
            )
            .unwrap();
        let graph = prepare_for_execution(pool.clone(), &progress, &Default::default()).unwrap();
        assert!(graph.descendants(1).any(|id| id == 4));
        assert!(graph.descendants(5).any(|id| id == 3));
        assert_eq!(graph.descendants(6).collect::<Vec<_>>(), [7]);
        assert_eq!(graph.descendants(7).count(), 0);
        let conn = pool.get().unwrap();
        let stale_exists: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE (from_id, to_id) IN ((4, 1), (7, 6)))",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(!stale_exists);
        conn.execute("INSERT INTO NormalLink VALUES (4, 1, 0, 1, 99)", [])
            .unwrap();
        drop(conn);

        let error = prepare_for_execution(pool, &progress, &Default::default()).unwrap_err();
        assert!(error.to_string().contains("would form a cycle"));
        assert!(error.to_string().contains("1 -> 2 -> 3 -> 4 -> 1"));
    }

    #[test]
    fn trace_ingest_commits_a_bounded_batch() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let mut trace_db = pool.get().unwrap();
        tupdb::db::create_dyn_io_temp_tables(&trace_db).unwrap();
        let mut io = IoConn::new(&mut trace_db).unwrap();
        let (sender, receiver) = crossbeam::channel::unbounded();
        let proc = ProcReceivers::new(
            crossbeam::channel::never(),
            receiver,
            crossbeam::channel::never(),
        );
        let root = std::env::temp_dir();
        let path = root.join("sample.h").to_string_lossy().into_owned();
        let id = 1234_i64 << 32;
        sender
            .send(EventHeader::new(
                id,
                id,
                EventType::ProcessCreation,
                String::new(),
                0,
            ))
            .unwrap();
        for _ in 0..600 {
            sender
                .send(EventHeader::new(id, id, EventType::Read, path.clone(), 0))
                .unwrap();
        }
        sender
            .send(EventHeader::new(
                id + 1,
                5678_i64 << 32,
                EventType::ProcessCreation,
                String::new(),
                0,
            ))
            .unwrap();
        sender
            .send(EventHeader::new(id, id, EventType::Open, path.clone(), 0))
            .unwrap();
        sender
            .send(EventHeader::new(id + 1, id + 1, EventType::Read, path, 0))
            .unwrap();
        let mut generations = HashMap::new();
        for (stored, pending) in [(1, 92), (3, 0)] {
            let mut select = Select::new();
            select.recv(&proc.trace_receiver);
            assert!(!proc
                .handle_trace(select.select(), &root, &mut generations, &mut io)
                .unwrap());
            assert_eq!(
                io.conn.fetch_io_for_generation(1234, 0).unwrap().len(),
                stored
            );
            assert_eq!(proc.trace_receiver.len(), pending);
            assert_eq!(io.raw_events, 604 - pending as u64);
            assert_eq!(io.file_rows, if pending == 0 { 4 } else { 1 });
            assert_eq!(io.sampled_peak, 604);
            assert!(io.conn.is_autocommit());
            assert_eq!(generations.get(&1234), Some(&0));
        }
        assert_eq!(io.conn.fetch_io_for_generation(1234, 1).unwrap().len(), 1);
    }

    #[test]
    fn verification_requires_a_paired_exclusive_file_lifetime() -> Result<()> {
        use EventType::{ExclusiveCreate, ExclusiveUnlink, Write};

        let root = std::env::current_dir()?;
        let scratch = tempfile::tempdir_in(&root)?;
        let path = scratch
            .path()
            .join("scratch")
            .to_string_lossy()
            .into_owned();
        let pool = TupConnectionPool::new(":memory:", 2);
        let mut trace = pool.get()?;
        tupdb::db::create_dyn_io_temp_tables(&mut trace)?;
        let mut db = pool.get()?;
        db.execute_batch(include_str!("../../tupdb/src/sql/node_table.sql"))?;
        db.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.');
             INSERT INTO Node (id, dir, type, name, flags) VALUES (11, 1, 1, 'archive', '');",
        )?;
        let rule = db.fetch_node_by_id(11)?.unwrap();
        let mut io = IoConn::new(&mut trace)?;
        let mut seen = HashSet::new();
        let cases: &[(&[EventType], bool)] = &[
            (&[ExclusiveCreate, Write, ExclusiveUnlink], true),
            (&[ExclusiveCreate, Write], false),
            (&[Write, ExclusiveCreate, ExclusiveUnlink], false),
            (&[ExclusiveCreate, Write, ExclusiveUnlink, Write], false),
            (&[Write, ExclusiveUnlink], false),
        ];
        for (i, (events, expected)) in cases.iter().enumerate() {
            let pid = 100 + i as u32;
            let id = i64::from(pid) << 32;
            for kind in *events {
                io.insert_trace(
                    &root,
                    &EventHeader::new(id, id, kind.clone(), path.clone(), 0),
                    &mut seen,
                )?;
            }
            let result = verify_test_node_io(pid, Some(0), &rule, "archive", &io, &mut db);
            assert_eq!(result.is_ok(), *expected, "{events:?}: {result:?}");
        }
        std::fs::write(&path, "remnant")?;
        let error = verify_test_node_io(100, Some(0), &rule, "archive", &io, &mut db).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("being written was not an output"),
            "{error:#}"
        );
        Ok(())
    }

    #[test]
    fn writing_another_rules_plain_input_fails_even_if_excluded() -> Result<()> {
        let pool = TupConnectionPool::new(":memory:", 2);
        let mut trace = pool.get()?;
        tupdb::db::create_dyn_io_temp_tables(&trace)?;
        let mut db = pool.get()?;
        db.execute_batch(include_str!("../../tupdb/src/sql/node_table.sql"))?;
        db.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.');
             INSERT INTO Node (id, dir, type, name, flags) VALUES
                (10, 1, 5, 'Tupfile', ''), (11, 1, 1, 'generate', ''),
                (12, 1, 0, 'shared.h', ''), (13, 1, 1, 'compile', ''),
                (14, 1, 8, '^shared[.]h$', '');
             INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid) VALUES
                (12, 11, 0, 1, 10), (12, 13, 0, 1, 10);",
        )?;
        let writer = db.fetch_node_by_id(11)?.unwrap();
        let mut io = IoConn::new(&mut trace)?;
        for (pid, event, kind) in [
            (100, EventType::Write, "plain"),
            (101, EventType::CreateOrOverwrite, "excluded"),
        ] {
            io.conn.insert_trace("shared.h", pid, 0, event as u8, 0)?;
            if kind == "excluded" {
                db.execute("INSERT INTO NormalLink VALUES (11, 14, 1, 8, 10, 0)", [])?;
            }
            let error = verify_test_node_io(pid as u32, Some(0), &writer, "generate", &io, &mut db)
                .unwrap_err()
                .to_string();
            assert!(error.contains("Missing dependency"), "{error}");
            for expected in ["shared.h", "generate", "compile", kind] {
                assert!(error.contains(expected), "{error}");
            }
        }

        db.execute("DELETE FROM NormalLink WHERE to_id=13", [])?;
        let rules = [(100, 11, "generate".into()), (200, 13, "compile".into())];
        let generations = HashMap::from([(100, 0), (200, 0)]);
        io.conn
            .insert_trace("shared.h", 200, 1, EventType::Read as u8, 0)?;
        io.index_readers(&rules, &generations)?;
        verify_test_node_io(100, Some(0), &writer, "generate", &io, &mut db)?;

        io.conn
            .insert_trace("shared.h", 200, 0, EventType::Read as u8, 0)?;
        io.index_readers(&rules, &generations)?;
        let error = verify_test_node_io(100, Some(0), &writer, "generate", &io, &mut db)
            .unwrap_err()
            .to_string();
        assert!(error.contains("compile"), "{error}");

        let reader = db.fetch_node_by_id(13)?.unwrap();
        let error =
            verify_test_node_io(200, Some(0), &reader, "compile", &io, &mut db).unwrap_err();
        assert!(error.to_string().contains("Missing dependency"), "{error}");
        db.as_ref().insert_observed_link(12, 13, RowType::Rule)?;
        io.readers.clear();
        let error = verify_test_node_io(100, Some(0), &writer, "generate", &io, &mut db)
            .unwrap_err()
            .to_string();
        assert!(error.contains("compile"), "{error}");
        db.execute_batch(
            "INSERT INTO Node(id, dir, type, name, srcid) VALUES
                (15, 1, 4, 'stamp', 11), (16, 1, 6, 'headers', NULL);
             INSERT INTO NormalLink (from_id,to_id,is_sticky,to_type,srcid) VALUES
                (11,15,1,4,10), (15,16,1,6,10), (16,13,0,1,10);",
        )?;
        verify_test_node_io(100, Some(0), &writer, "generate", &io, &mut db)?;
        verify_test_node_io(200, Some(0), &reader, "compile", &io, &mut db)?;

        io.conn
            .insert_trace("stamp", 201, 0, EventType::Read as u8, 0)?;
        verify_test_node_io(201, Some(0), &reader, "compile", &io, &mut db)?;
        db.execute("DELETE FROM NormalLink WHERE from_id=16", [])?;
        let error =
            verify_test_node_io(201, Some(0), &reader, "compile", &io, &mut db).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Missing dependency: rule 13 (compile) reads stamp generated by rule 11 (generate). \
             Add `<headers>` after `|` in the inputs of rule 13."
        );
        db.execute_batch(
            "INSERT INTO DirPathBuf VALUES (2, './bindings/tcl'), (3, './bindings/python');
             UPDATE Node SET dir=2 WHERE id=16;
             UPDATE Node SET dir=3 WHERE id=13;",
        )?;
        for pid in [200, 201] {
            let error = verify_test_node_io(pid, Some(0), &reader, "compile", &io, &mut db)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("Add `../tcl/<headers>` after `|`"),
                "{error}"
            );
        }
        // Do not recommend a group that also includes the reader's outputs.
        db.execute_batch(
            "INSERT INTO Node(id, dir, type, name, srcid) VALUES (17, 1, 4, 'main.o', 13);
             INSERT INTO NormalLink (from_id,to_id,is_sticky,to_type,srcid) VALUES
                (13,17,1,4,10), (17,16,1,6,10);",
        )?;
        let error = verify_test_node_io(201, Some(0), &reader, "compile", &io, &mut db)
            .unwrap_err()
            .to_string();
        assert!(
            error.ends_with("Add an explicit input or group dependency."),
            "{error}"
        );
        db.execute("UPDATE Node SET flags='i' WHERE id=13", [])?;
        verify_test_node_io(201, Some(0), &reader, "install", &io, &mut db)?;
        db.execute("UPDATE Node SET flags='i' WHERE id=11", [])?;
        let error =
            verify_test_node_io(201, Some(0), &reader, "install", &io, &mut db).unwrap_err();
        assert!(error.to_string().contains("Missing dependency"), "{error}");
        db.execute(
            "UPDATE NormalLink SET srcid=10 WHERE from_id=15 AND to_id=13",
            [],
        )?;
        verify_test_node_io(201, Some(0), &reader, "compile", &io, &mut db)?;
        Ok(())
    }

    #[test]
    fn failed_writer_requeues_all_unordered_readers_and_their_dependents() -> Result<()> {
        let pool = TupConnectionPool::new(":memory:", 2);
        let trace_db = pool.get()?;
        tupdb::db::create_dyn_io_temp_tables(&trace_db)?;
        let mut db = pool.get()?;
        db.execute_batch(include_str!("../../tupdb/src/sql/node_table.sql"))?;
        db.execute_batch(VERIFIED_OUTPUT_SCHEMA)?;
        tupdb::db::reset_build_timings(&db, 4)?;
        db.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.');
             INSERT INTO Node (id, dir, type, name) VALUES
                (10, 1, 5, 'Tupfile'), (11, 1, 1, 'generate'), (12, 1, 0, 'shared.h'),
                (13, 1, 1, 'compile'), (14, 1, 1, 'traced reader'), (16, 1, 6, 'objects'),
                (17, 1, 1, 'link'), (18, 1, 1, 'previously clean reader'),
                (19, 1, 0, 'other.h'), (20, 1, 8, '^other[.]h$');
             INSERT INTO Node (id, dir, type, name, srcid) VALUES (15, 1, 4, 'main.o', 13);
             INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid) VALUES
                (12, 13, 0, 1, 10), (13, 15, 1, 4, 10), (15, 16, 1, 6, 10),
                (16, 17, 0, 1, 10), (19, 18, 0, 1, 10), (11, 20, 1, 8, 10);
             UPDATE Node SET flags='', display_str='', srcid=10 WHERE type=1;",
        )?;
        let (completed, completed_rx) = crossbeam::channel::unbounded();
        let (trace, trace_rx) = crossbeam::channel::unbounded();
        let (spawned, spawned_rx) = crossbeam::channel::unbounded();
        // Commit the compiler and linker in an earlier batch. The traced-only
        // reader succeeds after the writer. Unrelated rules should stay clean.
        // The writer's own undeclared read must not hide its subsequent writes.
        trace_db.insert_trace("main.o", 11, 0, EventType::Read as u8, 0)?;
        for id in [13_i64, 17].into_iter().chain(100..228).chain([11, 14]) {
            if id >= 100 {
                db.execute(
                    "INSERT INTO Node (id, dir, type, name, flags, display_str, srcid)
                     VALUES (?1, 1, 1, 'unrelated' || ?1, '', '', 10)",
                    [id],
                )?;
            }
            db.mark_modified(id, &RowType::Rule)?;
            completed.send(CompletedRule {
                pid: id as u32,
                id,
                name: format!("rule {id}"),
                succeeded: true,
                elapsed: Duration::from_millis(5),
            })?;
            let pid = id << 32;
            trace.send(EventHeader::new(
                pid,
                pid,
                EventType::ProcessCreation,
                String::new(),
                0,
            ))?;
            let (path, event) = match id {
                11 => ("shared.h", EventType::Write),
                13 => ("main.o", EventType::Write),
                14 => ("shared.h", EventType::Read),
                17 => ("main.o", EventType::Read),
                _ => ("source.c", EventType::Read),
            };
            trace_db.insert_trace(path, id, 0, event as u8, 0)?;
        }
        trace_db.insert_trace("other.h", 11, 0, EventType::Write as u8, 0)?;
        drop((completed, trace, spawned));
        let poisoned = PoisonedState::new(false);
        let root = tempfile::tempdir()?;
        listen_to_processes(
            &mut db,
            trace_db,
            root.path(),
            || Ok(()),
            poisoned.clone(),
            ProcReceivers::new(completed_rx, trace_rx, spawned_rx),
            &TermProgress::new("test"),
        )?;
        let error = poisoned.take_errors().unwrap().to_string();
        assert!(
            error.contains("Missing dependency") && error.contains("wrote"),
            "{error}"
        );
        assert!(error.contains("Working directory: ."), "{error}");
        let mut pending: Vec<_> = db.fetch_rules_to_run()?.iter().map(Node::get_id).collect();
        pending.sort_unstable();
        assert_eq!(pending, [11, 13, 14, 17, 18]);
        let timed: i64 = db.query_row("SELECT count(*) FROM RuleTiming", [], |r| r.get(0))?;
        assert_eq!(timed, 132);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn pdb_io_is_ignored_only_during_build_verification() -> Result<()> {
        let pool = TupConnectionPool::new(":memory:", 2);
        let mut trace = pool.get()?;
        tupdb::db::create_dyn_io_temp_tables(&trace)?;
        let io = IoConn::new(&mut trace)?;
        let mut db = pool.get()?;
        db.execute_batch(include_str!("../../tupdb/src/sql/node_table.sql"))?;
        db.execute_batch(VERIFIED_OUTPUT_SCHEMA)?;
        db.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.');
             INSERT INTO Node (id, dir, type, name, flags) VALUES
                (10, 1, 5, 'Tupfile', ''), (11, 1, 1, 'link', ''),
                (12, 1, 0, 'shared.PDB', ''), (13, 1, 1, 'copy', ''),
                (14, 1, 0, 'old.pdb', '');
             INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid) VALUES
                (12, 13, 0, 1, 10), (14, 13, 0, 1, NULL);
             INSERT INTO ObservedOutput VALUES (11, './old.pdb');",
        )?;
        let writer = db.fetch_node_by_id(11)?.unwrap();
        let reader = db.fetch_node_by_id(13)?.unwrap();
        for event in [EventType::CreateOrOverwrite, EventType::Write] {
            io.conn.insert_trace("shared.PDB", 100, 0, event as u8, 0)?;
        }
        for event in [EventType::Open, EventType::Read, EventType::MapFile] {
            io.conn.insert_trace("old.pdb", 200, 0, event as u8, 0)?;
        }
        // A stale attribution must not fail the reader, even if it runs first.
        verify_test_node_io(200, Some(0), &reader, "copy", &io, &mut db)?;
        verify_test_node_io(100, Some(0), &writer, "link", &io, &mut db)?;
        let inputs = db.as_ref().rule_inputs_with_origin(13)?;
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].0.get_id(), 12);
        assert!(!inputs[0].1);
        let count: i64 = db.query_row("SELECT count(*) FROM ObservedOutput", [], |r| r.get(0))?;
        assert_eq!(count, 0);

        // An install rule may read a build PDB, but needs an edge to an install producer.
        db.execute_batch(
            "UPDATE Node SET flags='i' WHERE id=13;
             UPDATE Node SET type=4, srcid=11 WHERE id=14;
             INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid)
                VALUES (11, 14, 1, 4, 10);",
        )?;
        let reader = db.fetch_node_by_id(13)?.unwrap();
        verify_test_node_io(200, Some(0), &reader, "copy", &io, &mut db)?;
        db.execute("UPDATE Node SET flags='i' WHERE id=11", [])?;
        let error = verify_test_node_io(200, Some(0), &reader, "copy", &io, &mut db)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Missing dependency") && error.contains("old.pdb"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn rule_trace_uses_its_own_pid_generation() {
        let pool = TupConnectionPool::new(":memory:", 2);
        let mut trace_db = pool.get().unwrap();
        tupdb::db::create_dyn_io_temp_tables(&trace_db).unwrap();
        let mut rule_db = pool.get().unwrap();
        let gen_file = RowType::GenF as u8;
        let rule_type = RowType::Rule as u8;
        let file_type = RowType::File as u8;
        rule_db
            .execute_batch(&format!(
                "CREATE TABLE Node (id INTEGER PRIMARY KEY, mtime_ns INTEGER);
                 INSERT INTO Node VALUES (42, 0), (43, 0);
                 CREATE TABLE LiveNode (id INTEGER, dir INTEGER, type INTEGER, name TEXT, mtime_ns INTEGER, srcid INTEGER, flags TEXT);
                 CREATE TABLE DirPathBuf (id INTEGER, name TEXT);
                 CREATE TABLE NodeType (type_index INTEGER, type TEXT, class TEXT);
                 CREATE TABLE NormalLink (from_id INTEGER, to_id INTEGER, is_sticky INTEGER, to_type INTEGER, srcid INTEGER, last_seen_parse INTEGER NOT NULL DEFAULT 0, UNIQUE(from_id, to_id));
                 INSERT INTO NodeType VALUES ({file_type}, 'File', 'FILE_SYS');
                 INSERT INTO NodeType VALUES ({gen_file}, 'GenF', 'FILE_SYS');
                 INSERT INTO NodeType VALUES ({exclusion_type}, 'Excl', 'TUPLANG');
                 INSERT INTO DirPathBuf VALUES (1, './lib');
                 INSERT INTO LiveNode VALUES (42, 1, {rule_type}, 'link', 0, 1, '');
                 INSERT INTO LiveNode VALUES (43, 1, {gen_file}, 'sample.lib', 0, 42, '');
                 INSERT INTO LiveNode VALUES (44, 1, {file_type}, 'sample.h', 0, NULL, '');
                 INSERT INTO LiveNode VALUES (45, 1, {gen_file}, 'other.lib', 0, 99, '');
                 INSERT INTO LiveNode VALUES (46, 1, {exclusion_type}, '^lib/sample[.]exp$', 0, NULL, '');
                 INSERT INTO LiveNode VALUES (48, 1, {file_type}, 'sample.exp', 0, NULL, '');
                 CREATE VIEW LiveNormalLink AS SELECT * FROM NormalLink;
                 INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid)
                     VALUES (42, 46, 1, {exclusion_type}, 1), (48, 42, 0, {rule_type}, NULL);",
                exclusion_type = Excluded as u8,
            ))
            .unwrap();
        let rule = Node::new_rule(
            42,
            1,
            "link".into(),
            "Link library".into(),
            String::new(),
            1,
        );
        let io_conn = IoConn::new(&mut trace_db).unwrap();

        let error =
            verify_test_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut rule_db)
                .unwrap_err()
                .to_string();

        assert!(error.contains("No workspace file I/O was recorded for process 1234"));
        assert!(error.contains("after the trace was drained"));
        assert!(error.contains("Declared outputs:\n  ./lib/sample.lib"));
        assert!(error.contains("generation 0"));

        io_conn
            .conn
            .insert_trace("", 1234, 0, EventType::ProcessCreation as u8, 0)
            .unwrap();
        let error =
            verify_test_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut rule_db)
                .unwrap_err()
                .to_string();
        assert!(error.contains("saw the rule process"));

        io_conn
            .conn
            .insert_trace("./lib/sample.lib", 1234, 0, EventType::Write as u8, 0)
            .unwrap();
        #[cfg(windows)]
        let header = r"lib\sample.h";
        #[cfg(not(windows))]
        let header = "lib/sample.h";
        io_conn
            .conn
            .insert_trace(header, 1234, 0, EventType::MapFile as u8, 0)
            .unwrap();
        let outputs = ProcessIOChecker {
            conn: rule_db.as_ref(),
        }
        .fetch_outputs(42)
        .unwrap();
        assert!(output_matches_declared(
            &outputs,
            &r"lib\sample.exp".to_owned()
        ));
        assert!(!output_matches_declared(
            &outputs,
            &"other/sample.exp".to_owned()
        ));
        assert!(!output_matches_declared(
            &outputs,
            &"lib/sampleXexp".to_owned()
        ));
        io_conn
            .conn
            .insert_trace("lib/sample.exp", 1234, 0, EventType::Open as u8, 0)
            .unwrap();
        io_conn
            .conn
            .insert_trace("lib/sample.exp", 1234, 0, EventType::Write as u8, 0)
            .unwrap();
        // A later process reused the PID. Its events must stay out of this rule.
        io_conn
            .conn
            .insert_trace("./unrelated.obj", 1234, 1, EventType::Write as u8, 0)
            .unwrap();
        io_conn
            .conn
            .insert_trace("", 1234, 2, EventType::ProcessCreation as u8, 0)
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let undeclared_file = directory.path().join("undeclared.obj");
        std::fs::write(&undeclared_file, b"object").unwrap();
        let undeclared_file = undeclared_file.to_str().unwrap();
        for path in [directory.path().to_str().unwrap(), undeclared_file] {
            io_conn
                .conn
                .insert_trace(path, 1234, 0, EventType::Write as u8, 0)
                .unwrap();
        }
        let failure =
            verify_test_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut rule_db)
                .unwrap_err();
        assert!(
            failure.to_string().contains("undeclared.obj"),
            "{failure:#}"
        );
        let observed_edges = rule_db
            .query_row(
                "SELECT group_concat(from_id) FROM NormalLink WHERE to_id=42 AND srcid IS NULL",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap();
        assert_eq!(observed_edges, "48");

        io_conn
            .conn
            .execute(
                "DELETE FROM DynIO WHERE path_id = (SELECT id FROM DynIOPath WHERE path=?)",
                [undeclared_file],
            )
            .unwrap();
        #[cfg(windows)]
        for path in ["lib/compiler.pdb", r"lib\linker.PDB"] {
            io_conn
                .conn
                .insert_trace(path, 1234, 0, EventType::Write as u8, 0)
                .unwrap();
        }
        verify_test_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut rule_db).unwrap();
        let still_observed: bool = rule_db
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=48 AND to_id=42)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!still_observed);
        #[cfg(windows)]
        assert!(
            verify_test_node_io(1234, None, &rule, "Link library", &io_conn, &mut rule_db)
                .unwrap_err()
                .to_string()
                .contains("no matching rule process start")
        );
        let mut path_nodes = ObservedPathNodes::new();
        let mut linked_inputs = HashSet::new();
        let mut trace = TraceEvent {
            path_id: 1_i64 << 32,
            path: "./lib/other.lib".to_owned(),
            kind: EventType::Open as u8,
        };
        let mut timings = VerificationTimings::default();
        ProcessIOChecker {
            conn: rule_db.as_ref(),
        }
        .record_observed_input(
            &rule,
            &trace,
            &mut path_nodes,
            &mut linked_inputs,
            Some(&mut timings),
        )
        .unwrap();
        let generated_link: bool = rule_db
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=45 AND to_id=42)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!generated_link);
        rule_db.delete_stale_links(1, 1).unwrap();
        let dependency = rule_db
            .query_row("SELECT from_id, to_id, srcid FROM NormalLink", [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            })
            .unwrap();
        assert_eq!(dependency, (44, 42, None));
        trace.kind = EventType::Read as u8;
        let checker = ProcessIOChecker {
            conn: rule_db.as_ref(),
        };
        for _ in 0..2 {
            checker
                .record_observed_input(
                    &rule,
                    &trace,
                    &mut path_nodes,
                    &mut linked_inputs,
                    Some(&mut timings),
                )
                .unwrap();
        }
        assert_eq!(path_nodes.len(), 1);
        assert_eq!(timings.link_insert_attempts, 1);
        assert_eq!(timings.link_rows_inserted, 1);
        let generated_link: bool = rule_db
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=45 AND to_id=42)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(generated_link);

        rule_db
            .execute(
                "UPDATE LiveNode SET flags = ? WHERE id = 42",
                [tupparser::OUTPUT_PRESENCE_FLAG.to_string()],
            )
            .unwrap();
        verify_test_node_io(4321, Some(0), &rule, "Link library", &io_conn, &mut rule_db).unwrap();

        rule_db
            .execute_batch(
                "CREATE TABLE NodeSha (id INTEGER PRIMARY KEY, sha TEXT);
             CREATE TABLE ChangeList (id INTEGER PRIMARY KEY, type INTEGER, change INTEGER);
             INSERT INTO ChangeList VALUES (42, 1, 0), (47, 1, 0);
             UPDATE DirPathBuf SET name = '.';
             UPDATE LiveNode SET name = 'Cargo.toml' WHERE id = 43;",
            )
            .unwrap();
        rule_db.execute_batch(VERIFIED_OUTPUT_SCHEMA).unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        drop(io_conn);
        let (completed, completed_rx) = crossbeam::channel::unbounded();
        let (spawned, spawned_rx) = crossbeam::channel::unbounded();
        let (trace, trace_rx) = crossbeam::channel::unbounded();
        let poisoned = PoisonedState::new(false);
        poisoned.record_error(eyre!("another rule failed"));
        tupdb::db::reset_build_timings(&rule_db, 2).unwrap();
        for (pid, id, succeeded) in [(9, 47, false), (4321, 42, true)] {
            completed
                .send(CompletedRule {
                    pid,
                    id,
                    name: format!("rule {id}"),
                    succeeded,
                    elapsed: Duration::from_micros(1000 + id as u64),
                })
                .unwrap();
        }
        drop(completed);
        drop(spawned);
        listen_to_processes(
            &mut rule_db,
            trace_db,
            root,
            {
                let mut trace = Some(trace);
                move || {
                    let trace = trace.take().expect("trace stopped twice");
                    let id = 4321_i64 << 32;
                    trace.send(EventHeader::new(
                        id,
                        id,
                        EventType::ProcessCreation,
                        String::new(),
                        0,
                    ))?;
                    Ok(())
                }
            },
            poisoned.clone(),
            ProcReceivers::new(completed_rx, trace_rx, spawned_rx),
            &TermProgress::new("test"),
        )
        .unwrap();
        assert!(poisoned
            .take_errors()
            .unwrap()
            .to_string()
            .contains("Build failed (1 errors)"));

        let remaining = rule_db
            .query_row("SELECT id FROM ChangeList", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(remaining, 47);
        let timed: i64 = rule_db
            .query_row(
                "SELECT count(*) FROM RuleTiming WHERE elapsed_us = 1000 + rule_id",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(timed, 2);
        let mtime = rule_db
            .query_row("SELECT mtime_ns FROM Node WHERE id = 43", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        let path = root.join("Cargo.toml");
        assert_eq!(mtime, scan::metadata(&path).unwrap().file_mtime());
        assert_eq!(
            rule_db.fetch_saved_nodesha256(43).unwrap(),
            tupparser::transform::compute_hash(path).unwrap()
        );
    }

    #[test]
    fn changed_presence_output_reschedules_its_owner_and_consumer() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let conn = pool.get().unwrap();
        conn.execute_batch(include_str!("../../tupdb/src/sql/node_table.sql"))
            .unwrap();
        conn.execute_batch(
            "CREATE TABLE DirPathBuf (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO DirPathBuf VALUES (1, '.');
             INSERT INTO Node (id, dir, type, name, flags) VALUES (10, 1, 5, 'Tupfile', '');
             INSERT INTO Node (id, dir, type, name, flags, srcid) VALUES
                (11, 1, 1, 'produce', 'p', 10), (12, 1, 4, 'Cargo.toml', '', 11),
                (13, 1, 1, 'consume', '', 10);
             UPDATE Node SET display_str = '' WHERE type = 1;
             INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid)
                VALUES (11, 12, 1, 4, 10), (12, 13, 0, 1, 10);",
        )
        .unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let hash = tupparser::transform::compute_hash(root.join("Cargo.toml")).unwrap();
        conn.execute_batch(VERIFIED_OUTPUT_SCHEMA).unwrap();
        conn.execute("INSERT INTO VerifiedOutput VALUES (12, 11, ?1)", [&hash])
            .unwrap();
        reschedule_stale_presence_outputs(&conn, root, |_| true).unwrap();
        assert!(conn.fetch_rules_to_run().unwrap().is_empty());

        // A reparse may record the current bytes in NodeSha without the owner running.
        conn.update_node_sha(12, &hash).unwrap();
        conn.execute(
            "UPDATE VerifiedOutput SET hash = 'different fingerprint'",
            [],
        )
        .unwrap();
        reschedule_stale_presence_outputs(&conn, root, |_| false).unwrap();
        assert!(conn.fetch_rules_to_run().unwrap().is_empty());
        reschedule_stale_presence_outputs(&conn, root, |_| true).unwrap();
        let mut scheduled: Vec<_> = conn
            .fetch_rules_to_run()
            .unwrap()
            .iter()
            .map(Node::get_id)
            .collect();
        scheduled.sort_unstable();
        assert_eq!(scheduled, [11, 13]);
    }

    #[test]
    fn required_outputs_must_be_existing_files() {
        let root = env!("CARGO_MANIFEST_DIR");
        assert!(check_required_outputs(&[format!("{root}/Cargo.toml")]).is_ok());
        assert!(check_required_outputs(&[format!("{root}/src")])
            .unwrap_err()
            .contains("src is not a file"));
        assert!(
            check_required_outputs(&[format!("{root}/src/missing-import.lib")])
                .unwrap_err()
                .contains("missing-import.lib is unavailable")
        );
    }

    #[test]
    fn output_write_lookup_reads_past_open_records_and_normalizes_paths() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let trace_db = pool.get().unwrap();
        #[cfg(windows)]
        let output = r"lib\sample.obj";
        #[cfg(not(windows))]
        let output = "lib/sample.obj";
        tupdb::db::create_dyn_io_temp_tables(&trace_db).unwrap();
        for (path, gen, kind) in [
            ("stale.obj", 0, EventType::Write),
            (output, 1, EventType::Open),
            (output, 1, EventType::Write),
            (output, 1, EventType::Write),
        ] {
            trace_db
                .insert_trace(path, 1234, gen, kind as u8, 0)
                .unwrap();
        }
        let paths = trace_db
            .fetch_io_paths(1234, EventType::Write as u8)
            .unwrap();
        assert_eq!(paths, [output]);
        assert!(same_workspace_path(&paths[0], "./lib/sample.obj"));
        let declared_paths = HashSet::from([workspace_path("./lib/sample.obj")]);
        assert!(declared_paths.contains(workspace_path(&paths[0])));
    }

    #[test]
    fn failure_summary_includes_every_recorded_rule_even_when_stopping_early() {
        for keep_going in [false, true] {
            let progress = TermProgress::new("test");
            let poisoned = PoisonedState::new(keep_going);
            let output =
                clean_rule_output(b"\x1b[31mcompiler diagnostic\x1b[0m\r\nnext\r\x1b[2Klast");
            assert_eq!(output, "compiler diagnostic\nnext\nlast");
            let details = format_rule_failure(Path::new("src"), "", "exited with status 1");
            poisoned.record_rule_failure(&progress, "compile", &details);
            poisoned.record_diagnostics(&progress, "compile", Path::new("src"), &output, true);
            poisoned.record_rule_failure(&progress, "link", "\nmissing library");
            poisoned.record_diagnostics(
                &progress,
                "lint",
                Path::new("tests"),
                "lint warning",
                false,
            );
            let summary = poisoned
                .finish_execution(&progress)
                .unwrap_err()
                .to_string();
            for expected in [
                "Build failed (2 errors)",
                "compile Fail",
                "Working directory: src",
                "compile:\nWorking directory: src\ncompiler diagnostic",
                "lint:\nWorking directory: tests\nlint warning",
                "status 1\n\nlink Fail\nmissing library",
            ] {
                assert!(summary.contains(expected), "{summary}");
            }
            assert_eq!(poisoned.poisoned.load(Ordering::Relaxed), !keep_going);
        }
    }
}
