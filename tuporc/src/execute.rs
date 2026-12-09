use crate::eyre::WrapErr;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::iter::FromIterator;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::thread::yield_now;
use std::time::{Duration, Instant};

use bimap::hash::BiHashMap;
use bimap::BiMap;
use crossbeam::channel::{Receiver, Select, SelectedOperation};
//use ex::shell;
use eyre::{eyre, Report, Result};
use incremental_topo::IncrementalTopo;
use log::debug;
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use tupdb::db::{start_io_connection, Node, TupConnection, TupConnectionPool};
#[cfg(windows)]
use crate::elevation::TraceSession;
#[cfg(not(windows))]
use tupetw::DynDepTracker as TraceSession;
use tupetw::{EventHeader, EventType};
use tupparser::buffers::{BufferObjects, PathBuffers};
use tupparser::decode::decode_group_captures;
use tupparser::statements::{Loc, TupLoc};
use tupparser::TupPathDescriptor;
use incremental_topo::Node as N;

use crate::parse::{cancel_flag, ConnWrapper};
use crate::{TermProgress};
use tupdb::db::RowType;
use tupdb::db::RowType::Excluded;
use tupdb::deletes::LibSqlDeletes;
use tupdb::error::{AnyError, DbResult};
use tupdb::inserts::LibSqlInserts;
use tupdb::queries::LibSqlQueries;

#[derive(Debug, Clone)]
struct PoisonedState {
    keep_going: bool,
    poisoned: Arc<AtomicBool>,
    errors: Arc<Mutex<Vec<Report>>>,
}

impl PoisonedState {
    fn new(keep_going: bool) -> Self {
        Self {
            keep_going,
            poisoned: Arc::new(AtomicBool::new(false)),
            errors: Arc::new(Mutex::new(Vec::new())),
        }
    }
    fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Relaxed) || cancel_flag().load(Ordering::Relaxed)
    }
    fn record_error(&self, err: Report) {
        let mut guard = self.errors.lock();
        guard.push(err);
        if !self.keep_going {
            self.poisoned.store(true, Ordering::SeqCst);
        }
    }
    fn record_rule_failure(&self, progress: &TermProgress, headline: &str, details: &str) {
        self.record_error(eyre!("{headline} Fail{details}"));
        progress.println_rule(headline, false, details);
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
        Some(eyre!("Build failed ({} errors).\n\n{details}", errors.len()))
    }
    fn should_stop(&self) -> bool {
        if cancel_flag().load(Ordering::Relaxed) {
            return true;
        }
        self.poisoned.load(Ordering::SeqCst)
    }
}
use std::collections::{HashSet, VecDeque};
/// Find one path `start -> ... -> goal` using only IncrementalTopo queries.
///
/// This is *debug-only* and can be expensive on big graphs because we don't have adjacency lists.
/// Strategy:
///  1) Candidate set = descendants(start) plus start
///  2) Prune candidates to only those that can still reach `goal` (via contains_transitive_dependency)
///  3) BFS where "neighbors(u)" are found by scanning `candidates` and testing contains_dependency(u,v)
fn find_path_via_queries(
    dag: &IncrementalTopo,
    start: &N,
    goal: &N,
    max_candidates: usize,
    max_bfs_visits: usize,
) -> Option<Vec<N>> {
    if start == goal {
        return Some(vec![start.clone()]);
    }

    // Quick sanity: If there's no transitive path, there's nothing to reconstruct.
    if !dag.contains_transitive_dependency(start, goal) {
        return None;
    }

    // 1) Collect descendants(start)
    let mut candidates: Vec<N> = Vec::new();
    candidates.push(start.clone());

    // descendants_unsorted yields (topo_rank, Node) pairs
    if let Ok(it) = dag.descendants_unsorted(start) {
        for (_rank, n) in it {
            candidates.push(n);
            if candidates.len() >= max_candidates {
                break; // safety cap
            }
        }
    }

    // 2) Prune: keep only nodes that can still reach goal (or are goal)
    //    This shrinks the scan space massively in many real graphs.
    let mut pruned: Vec<N> = Vec::with_capacity(candidates.len());
    for n in &candidates {
        if n == goal || dag.contains_transitive_dependency(n, goal) {
            pruned.push(n.clone());
        }
    }

    let pruned_set: HashSet<N> = pruned.iter().copied().collect();

    // 3) BFS with "neighbor discovery" by probing contains_dependency(u,v)
    let mut q = VecDeque::new();
    let mut parent: HashMap<N, N> = HashMap::new();

    q.push_back(start);
    parent.insert(*start, *start);

    let mut visits = 0usize;

    while let Some(u) = q.pop_front() {
        visits += 1;
        if visits > max_bfs_visits {
            break;
        }

        // neighbors(u) = { v in pruned_set | direct edge u->v exists }
        // contains_dependency checks direct edge existence
        for v in &pruned {
            if v == u || parent.contains_key(&v) {
                continue;
            }
            if !pruned_set.contains(&v) {
                continue;
            }
            if dag.contains_dependency(u, v) {
                parent.insert(*v, *u);

                if v == goal {
                    // reconstruct path
                    let mut path = vec![goal.clone()];
                    let mut cur = goal;
                    while cur != start {
                        cur = &parent[cur];
                        path.push(cur.clone());
                    }
                    path.reverse();
                    return Some(path);
                }

                q.push_back(v);
            }
        }
    }

    None
}

/// Helper: call this when add_dependency(prec, succ) fails with CycleDetected.
/// It prints the discovered cycle: succ -> ... -> prec -> succ
fn print_cycle_on_failure(
    dag: &IncrementalTopo,
    prec: N,
    succ: N,
    bimap: BiHashMap<i32, incremental_topo::Node>,
) -> String {
    // If add_dependency(prec, succ) fails with CycleDetected, then succ reaches prec already.
    // So we search succ -> ... -> prec.
    let path = find_path_via_queries(dag, &succ, &prec, 200_000, 5_000_000);

    let prec_db_id = bimap.get_by_right(&prec).cloned();
    let succ_db_id = bimap.get_by_right(&succ).cloned();
    match path {
        Some(p) => {
            let e1 = format!(" Adding edge prec -> succ would form a cycle:\n attempted edge: {:?} -> {:?}",
                             prec_db_id, succ_db_id);
            let e2 =
            format!(
                "  existing path:  {}",
                p.iter().map(|n| format!("{}", bimap.get_by_right(n).unwrap_or(&0))).collect::<Vec<_>>().join(" -> ")
            );
            let e3 = format!(
                "  full cycle:     {} -> {:?}",
                p.iter().map(|n| format!("{}", bimap.get_by_right(n).unwrap_or(&0))).collect::<Vec<_>>().join(" -> "),
                succ_db_id
            );
            e1 + &e2 + &e3
        }
        None => {
            "CycleDetected reported, but failed to reconstruct a path (caps too small?).".to_string()
        }
    }
}

fn prepare_for_execution(
    connection_pool: TupConnectionPool,
    term_progress: &TermProgress,
) -> Result<(IncrementalTopo, BiHashMap<i32, incremental_topo::Node>)> {
    let mut dag = IncrementalTopo::new();
    let mut unique_node_ids = HashMap::new();
    term_progress.clear();
    term_progress.set_message("Preparing for execution");
    let mut conn = connection_pool.get()?;
    let pbar = term_progress.get_main();
    let mut observed_edges = Vec::new();
    let mut cyclic_edges = Vec::new();
    {
        let mut add_edge = |x, y, observed| -> std::result::Result<(), AnyError> {
            let from = *unique_node_ids.entry(x).or_insert_with(|| dag.add_node());
            let to = *unique_node_ids.entry(y).or_insert_with(|| dag.add_node());
            if dag.add_dependency(from, to).is_err() {
                if observed {
                    cyclic_edges.push((x, y));
                    return Ok(());
                }
                term_progress.abandon(&pbar, "Cyclic dependency detected!");
                let bimap = BiHashMap::from_iter(unique_node_ids.iter().map(|(&id, &node)| (id, node)));
                return Err(AnyError::from(print_cycle_on_failure(&dag, from, to, bimap)));
            }
            term_progress.progress(&pbar);
            Ok(())
        };

        conn.for_each_link_with_origin(|from, to, observed| {
            if observed {
                observed_edges.push((from, to));
                Ok(())
            } else {
                add_edge(from, to, false)
            }
        })?;
        for (from, to) in observed_edges {
            add_edge(from, to, true)?;
        }
    }
    if !cyclic_edges.is_empty() {
        let tx = conn.transaction()?;
        for (from, to) in &cyclic_edges {
            tx.execute(
                "DELETE FROM NormalLink WHERE from_id = ?1 AND to_id = ?2
                 AND srcid IS NULL AND is_sticky = 0 AND to_type IN (1, 10)",
                (from, to),
            )?;
        }
        tx.commit()?;
        for (from, to) in cyclic_edges {
            log::warn!("Discarded observed input {from} -> {to} because it would create a dependency cycle");
        }
    }
    Ok((
        dag,
        BiHashMap::<i32, incremental_topo::Node>::from_iter(
            unique_node_ids.iter().map(|(x, y)| (*x, y.clone())),
        ),
    ))
}

#[derive(Debug, Clone)]
pub(crate) struct ExecOptions {
    pub keep_going: bool, // keep going even if some rules fail
    pub term_progress: TermProgress,
    pub num_jobs: usize, // number of parallel jobs
    pub timeout: std::time::Duration, // timeout for each rule
    /// Verbose output
    #[allow(unused)]
    pub verbose: bool,
}
impl Default for ExecOptions {
    fn default() -> Self {
        Self {
            keep_going: false,
            term_progress: TermProgress::new("Executing rules"),
            num_jobs: num_cpus::get(),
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
) -> Result<()> {
    let io_conn = start_io_connection(1)?.get()?;
    io_conn
        .clear_dynamic_io()
        .wrap_err("Clearing trace events from previous updates")?;

    let (dag, node_bimap) =
        prepare_for_execution(connection_pool.clone(), &exec_options.term_progress)?;

    let tup_connection = connection_pool.get()?;
    let target_ids = get_target_ids(&tup_connection, &root, target)?;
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
    let mut rule_nodes = tup_connection.fetch_rules_to_run()?;
    rule_nodes.extend(tup_connection.fetch_tasks_to_run()?);
    let rule_nodes = rule_nodes
        .into_iter()
        .map(f)
        .collect::<DbResult<Vec<Node>>>()?;
    if rule_nodes.is_empty() {
        exec_options.term_progress.finish_main("Nothing to do");
        println!("Nothing to do");
        return Ok(());
    }
    if !target.is_empty() && target_ids.is_empty() {
        return Err(eyre!("No rules found for targets: {:?}", target));
    }
    drop(tup_connection);
    let _ = exec_nodes_to_run(
        connection_pool.clone(),
        rule_nodes,
        &node_bimap,
        &dag,
        root.as_path(),
        &target_ids,
        &exec_options,
        io_conn,
    )?;

    Ok(())
}

#[derive(Debug, Clone)]
struct ProcReceivers {
    child_id_receiver: Receiver<(u32, (i64, String, bool))>,
    trace_receiver: Receiver<EventHeader>,
    spawned_child_id_receiver: Receiver<u32>,
    end_completed_child_ids: bool,
    end_spawned_child_ids: bool,
    end_trace: bool,
}

impl ProcReceivers {
    fn new(
        child_id_receiver: Receiver<(u32, (i64, String, bool))>,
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
    fn should_stop_trace(&self) -> bool {
        self.end_completed_child_ids && self.end_spawned_child_ids && !self.end_trace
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
        _process_checker: &mut ProcessIOChecker,
        rules_to_verify: &mut RulesToVerify,
    ) -> Result<bool> {
        let mut end_receive = false;
        if let Ok((child_id, (rule_id, rule_name, succeeded))) = {
            operation.recv(&self.child_id_receiver).map_err(|_| {
                debug!("no more children  expected");
                end_receive = true;
            })
        } {
            log::info!(
                "Child id {} finished executing rule: {}",
                child_id,
                rule_name
            );
            if succeeded {
                rules_to_verify.add(child_id, rule_id, rule_name);
            } else {
                debug!("Error running rule: {}", rule_name);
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
            let batch = std::iter::once(evt_header).chain(r.try_iter().take(511));
            let tx = io_conn.conn.unchecked_transaction()
                .wrap_err("Could not start an I/O trace batch")?;
            for event in batch {
                if event.get_event_type() == EventType::ProcessCreation
                    && event.get_process_id() == event.get_parent_process_id()
                    && event.get_process_gen() == event.get_parent_process_gen()
                {
                    rule_generations.insert(event.get_process_id(), event.get_process_gen());
                }
                io_conn.insert_trace(root, &event)
                    .wrap_err("Could not record file I/O")?;
            }
            tx.commit().wrap_err("Could not commit the I/O trace batch")?;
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
        process_checker: &mut ProcessIOChecker,
        rules_to_verify: &mut RulesToVerify,
        root: &Path,
        rule_generations: &mut HashMap<u32, u32>,
        io_conn: &mut IoConn,
        children: &mut std::collections::BTreeSet<u32>,
        poisoned: &PoisonedState,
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
                            self.handle_child_ids(operation, process_checker, rules_to_verify)?;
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
                if poisoned.is_poisoned() {
                    break;
                }
            }
            Ok((index_child_ids, index_trace, index_spawned_child))
        }
    }
}

fn get_target_ids(conn: &TupConnection, root: &Path, targets: &[String]) -> Result<Vec<i64>> {
    let dir = std::env::current_dir()?;
    let bo = BufferObjects::new(root);
    let dir_desc = bo
        .add_abs(&dir)
        .wrap_err("While adding current directory to path list")?;
    let mut dir_ids = Vec::new();
    for t in targets {
        let path_desc = dir_desc.join(t.as_str())?;
        let path = bo.get_path(&path_desc);
        let id = conn.fetch_dirid_by_path(path.as_path())
            .wrap_err_with(|| format!("Target not found: {}", t))?;
        dir_ids.push(id);
    }
    let mut rule_ids = Vec::new();
    for dirid in dir_ids.iter() {
        conn.for_each_rule_in_dir(*dirid, |r| {
            rule_ids.push(r);
            Ok(())
        })?;
    }
    Ok(rule_ids)
}
struct RunningChild {
    child: Child,
    display: String,
    command_output: String,
    directory: PathBuf,
    started: Instant,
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
    dirpath: &Path,
    spawned_child_id_sender: &crossbeam::channel::Sender<u32>,
    children: &mut Vec<Arc<Mutex<RunningChild>>>,
    verbose: bool,
) -> Result<()> {
    let command_line = rule_node.get_name();
    let mut cmd = tupcompat::shell(command_line);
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
    if let Err(e) = spawned_child_id_sender.send(ch_id) {
        return Err(stop_after_setup_error(
            &mut ch,
            &format!("Failed to track rule process: {e}"),
        ));
    }

    children.push(Arc::new(Mutex::new(RunningChild {
        child: ch,
        display: rule_label(rule_node).to_owned(),
        command_output: rule_command_output(rule_node, verbose),
        directory: dirpath.to_owned(),
        started: Instant::now(),
        stdout: Some(stdout),
        stderr: Some(stderr),
    })));
    Ok(())
}

fn exec_nodes_to_run(
    connection_pool: TupConnectionPool,
    mut rule_nodes: Vec<Node>,
    fwd_refs: &BiMap<i32, incremental_topo::Node>,
    dag: &IncrementalTopo,
    root: &Path,
    target_ids: &[i64],
    exec_options: &ExecOptions,
    io_conn: TupConnection,
) -> Result<()> {
    // order the rules based on their dependencies
    let keep_going = exec_options.keep_going;
    let verbose = exec_options.verbose;
    let num_threads = exec_options.num_jobs;
    let term_progress = &exec_options.term_progress;
    let timeout =  &exec_options.timeout;
    let conn = connection_pool.get()?;
    let (trace_sender, trace_receiver) = crossbeam::channel::unbounded();
    let (completed_child_id_sender, completed_child_id_receiver) = crossbeam::channel::unbounded();
    let (spawned_child_id_sender, spawned_child_id_receiver) = crossbeam::channel::unbounded();
    let mut valid_rules = Vec::new();

    if target_ids.is_empty() {
        valid_rules = rule_nodes;
    } else {
        for r in rule_nodes.drain(..) {
            let id = r.get_id() as i32;
            if let Some(rule_node_in_dag) = fwd_refs.get_by_left(&id) {
                for target_id in target_ids.iter() {
                    let t = *target_id as i32;
                    if t == id {
                        valid_rules.push(r);
                        break;
                    }
                    if let Some(target_node_in_dag) = fwd_refs.get_by_left(&t) {
                        if dag.contains_transitive_dependency(rule_node_in_dag, target_node_in_dag)
                        {
                            valid_rules.push(r);
                            break;
                        }
                    }
                }
            }
        }
        if valid_rules.is_empty() {
            println!("No rules to run!");
            return Ok(());
        }
    }
    let mut topo_order = HashMap::new();
    let rule_ids = valid_rules
        .iter()
        .map(|r| r.get_id() as i32)
        .collect::<std::collections::BTreeSet<i32>>();
    for r in valid_rules.iter() {
        let id = r.get_id() as i32;
        debug!("checking rule {} descendants in dag", id);
        fwd_refs
            .get_by_left(&id)
            .map(|rule_node_in_dag| -> Result<()> {
                let _ = topo_order.entry(id).or_insert(0);
                dag.descendants_unsorted(rule_node_in_dag)
                    .map(|x| {
                        x.for_each(|(order, ref dag_node)| {
                            let id = fwd_refs.get_by_right(dag_node).unwrap();
                            if rule_ids.contains(id) {
                                let o = topo_order.entry(*id).or_insert(order);
                                if order.cmp(o) == std::cmp::Ordering::Greater {
                                    *o = order;
                                }
                            }
                        });
                    })
                    .expect(&*format!(
                        "unable to sort rules to run from {}",
                        r.get_name()
                    ));
                Ok(())
            });
    }
    //let descendant_count = topo_order.len();
    let mut topo_orders_set = std::collections::BTreeSet::new();
    for v in valid_rules.iter() {
        topo_orders_set.insert(topo_order.get(&(v.get_id() as i32)).unwrap());
    }
    let poisoned = PoisonedState::new(keep_going);
    let num_threads = std::cmp::min(connection_pool.max_size() as usize,
                                    std::cmp::min(num_threads, valid_rules.len()));
    term_progress.set_main_len(valid_rules.len() as u64, "Executing rules");
    let _ = cancel_flag();
    valid_rules.sort_by(|x, y| {
        let xid = x.get_id() as i32;
        let yid = y.get_id() as i32;
        topo_order
            .get(&xid)
            .unwrap()
            .cmp(topo_order.get(&yid).unwrap())
    });
    let mut dirpaths = Vec::new();
    {
        for r in valid_rules.iter() {
            let path = conn.fetch_dirpath(r.get_dir()).map_err(|_| {
                AnyError::from(format!(
                    "unable to fetch dirpath {} for rule: {}",
                    r.get_dir(),
                    r.get_name()
                ))
            })?;
            dirpaths.push(path);
        }
    }
    let mut min_idx = 0;

    let rule_for_child_id: BTreeMap<u32, (i64, String)> = BTreeMap::new();
    let rule_for_child_id = Arc::from(RwLock::new(rule_for_child_id));
    #[cfg(windows)]
    let tracker = TraceSession::start(trace_sender)?;
    #[cfg(not(windows))]
    let tracker = {
        let mut tracker = TraceSession::build(std::process::id(), trace_sender);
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
            let proc_receivers = ProcReceivers::new(
                completed_child_id_receiver,
                trace_receiver,
                spawned_child_id_receiver,
            );
            let pool = connection_pool.clone();
            let term_progress = term_progress.clone();
            s.spawn(move |_| {
                let mut conn = pool.get().expect("Failed to get connection from pool");
                if let Err(e) =
                    listen_to_processes(
                        &mut conn, io_conn, root, tracker, poisoned.clone(), proc_receivers,
                        &term_progress,
                    )
                {
                    poisoned.poisoned.store(true, Ordering::SeqCst);
                    poisoned.record_error(e.wrap_err("Error while listening to processes"));
                }
            });
        }
        for o in topo_orders_set {
            let max_idx = valid_rules.partition_point(|x| {
                let id = x.get_id() as i32;
                topo_order.get(&id).unwrap().cmp(&o) != std::cmp::Ordering::Greater
            }); // we limit ourselves to nodes with same topo order, so that dependent rules are run later

            rule_for_child_id.write().clear();
            if min_idx == max_idx {
                continue;
            }
            let (child_to_wait_tx, child_to_wait_rx) = crossbeam::channel::unbounded::<Arc<Mutex<RunningChild>>>();
            let (slot_tx, slot_rx) = crossbeam::channel::bounded(num_threads);
            for _ in 0..num_threads {
                slot_tx.send(()).unwrap(); // initially we allow execution of num_threads rules,
                // after that a thread will only send on slot_tx after it finishes executing a rule and is ready to execute another one
            }

            let wg = crossbeam::sync::WaitGroup::new();
            for _ in 0..num_threads {
                let poisoned = poisoned.clone();
                let child_to_wait_rx = child_to_wait_rx.clone();
                let completed_child_id_sender = completed_child_id_sender.clone();
                let rule_for_child_id = rule_for_child_id.clone();
                let wg = wg.clone();
                let term_progress = term_progress.clone();
                let slot_tx = slot_tx.clone();
                s.spawn(move |_| {
                    while let Ok(child) = child_to_wait_rx.recv() {
                        let (finished, failed) =
                            wait_for_children(poisoned.clone(), child, &term_progress, &timeout);
                        for (id, succeeded) in finished
                            .iter()
                            .map(|i| (*i, true))
                            .chain(failed.iter().map(|j| (*j, false)))
                        {
                            let rule_for_child_id = rule_for_child_id.read();
                            if let Some((rule_id, rule_name)) = rule_for_child_id.get(&id).cloned() {
                                let _ = completed_child_id_sender
                                    .send((id, (rule_id, rule_name, succeeded)));
                            }
                        }
                        slot_tx.send(()).ok();
                    }
                    drop(wg);
                });
            }
            drop(child_to_wait_rx);

            for (j, _) in (min_idx..max_idx).zip(&slot_rx) {
                let rule_node = &valid_rules[j];
                if poisoned.should_stop() {
                    break;
                } else {
                    let mut children = Vec::new();
                    if let Err(e) = execute_rule(
                        rule_node,
                        &dirpaths[j],
                        &spawned_child_id_sender,
                        &mut children,
                        verbose,
                    ) {
                        let details = format_rule_failure(
                            &dirpaths[j],
                            &rule_command_output(rule_node, verbose),
                            &format!("{e:#}"),
                        );
                        poisoned.record_rule_failure(term_progress, rule_label(rule_node), &details);
                        term_progress.update_main();
                        if poisoned.should_stop() {
                            break;
                        }
                        slot_tx.send(())?;
                        continue;
                    }
                    for child in children {
                        #[cfg(windows)]
                        traced_children.push(Arc::clone(&child));
                        let id = child.lock().child.id();
                        rule_for_child_id
                            .write()
                            .insert(id, (rule_node.get_id(), rule_label(rule_node).to_owned()));
                        child_to_wait_tx.send(child).unwrap();
                    }
                }
            }
            drop(child_to_wait_tx);

            wg.wait(); // wait for all processes to finish before next topo order rules are executed
            min_idx = max_idx;

            if poisoned.should_stop() {
                break;
            }
        } // min_topo_order..max topo order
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
    if let Some(err) = poisoned.take_errors() {
        return Err(err);
    }
    if poisoned.should_stop() {
        eyre::bail!("Build stopped before all rules could be executed");
    }
    Ok(())
}

fn wait_for_children(
    poisoned: PoisonedState,
    child: Arc<Mutex<RunningChild>>,
    term_progress: &TermProgress,
    timeout: &Duration,
) -> (Vec<u32>, Vec<u32>) {
    let mut ch = child.lock();
    let id = ch.child.id();
    let mut join_output = true;
    let mut outcome = loop {
        match ch.child.try_wait() {
            Ok(Some(status)) => break if status.success() {
                Ok(())
            } else {
                Err(format!("exited with {status}"))
            },
            Err(e) => {
                let _ = ch.child.kill();
                let _ = ch.child.wait();
                join_output = false;
                break Err(format!("could not wait for process: {e}"));
            }
            Ok(None) if ch.started.elapsed() > *timeout => {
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
            Ok(None) => thread::sleep(Duration::from_millis(1)),
        }
    };
    let RunningChild {
        display,
        command_output,
        directory,
        stdout,
        stderr,
        ..
    } = &mut *ch;
    let mut output = std::mem::take(command_output);
    for (name, reader) in [
        ("stdout", stdout.take().expect("stdout reader already joined")),
        ("stderr", stderr.take().expect("stderr reader already joined")),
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
        let bytes = reader.output.lock();
        if !bytes.is_empty() {
            output.push('\n');
            output.push_str(name);
            output.push_str(":\n");
            output.push_str(clean_rule_output(&bytes).trim_end());
        }
    }
    term_progress.update_main();
    if let Err(reason) = outcome {
        let details = format_rule_failure(directory, &output, &reason);
        poisoned.record_rule_failure(term_progress, display, &details);
        (Vec::new(), vec![id])
    } else {
        term_progress.println_rule(display, true, &output);
        (vec![id], Vec::new())
    }
}

fn rule_label(rule: &Node) -> &str {
    let display = rule.get_display_str().trim();
    if display.is_empty() {
        rule.get_name()
    } else {
        display
    }
}

fn rule_command_output(rule: &Node, verbose: bool) -> String {
    let command = rule.get_name();
    if verbose && rule_label(rule) != command {
        format!("\nCommand:\n{command}")
    } else {
        String::new()
    }
}

fn clean_rule_output(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    console::strip_ansi_codes(&text).replace("\r\n", "\n").replace('\r', "\n")
}

fn format_rule_failure(directory: &Path, output: &str, reason: &str) -> String {
    format!(
        "\nWorking directory: {}{output}\nRule failed: {reason}",
        directory.display()
    )
}

struct ProcessIOChecker<'a> {
    conn: &'a TupConnection,
}

struct IoConn<'b> {
    conn: &'b TupConnection,
}

struct RulesToVerify {
    to_verify: Vec<(u32, i64, String)>,
}

impl RulesToVerify {
    fn add(&mut self, child_id: u32, rule_id: i64, rule_name: String) {
        self.to_verify.push((child_id, rule_id, rule_name));
    }
}

impl<'a> ProcessIOChecker<'a> {
    fn new(conn: &'a mut TupConnection) -> Result<Self> {
        let s = Self { conn };
        Ok(s)
    }

    fn fetch_node_by_id(&self, node_id: i64) -> Result<Node> {
        let node = self
            .conn
            .fetch_node_by_id(node_id)?
            .ok_or_else(|| eyre!("Node with id {} not found", node_id))?;
        Ok(node)
    }
    fn fetch_inputs(&mut self, rule_id: i32) -> Result<Vec<Node>> {
        let mut nodes = Vec::new();
        self.conn.for_each_rule_input(rule_id as _, |node| {
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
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

    fn mark_rule_succeeded(&mut self, rule_id: i64) -> Result<()> {
        self.conn.mark_rule_succeeded(rule_id)?;
        Ok(())
    }

    fn record_observed_input(&self, rule: &Node, path: &str, event_type: u8) -> Result<()> {
        let input = match self.conn.fetch_node_by_path(path) {
            Ok(node) => node,
            Err(error) if error.is_query_returned_no_rows() => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        // Opening another rule's output can be a probe without reading it.
        if !input.is_file()
            || (input.get_type().is_generated() && event_type != EventType::Read as u8)
        {
            return Ok(());
        }
        // Keep declared edges, and leave observed edges outside Tupfile reparse cleanup.
        self.conn
            .prepare_cached(
                "INSERT OR IGNORE INTO NormalLink (from_id, to_id, is_sticky, to_type)
                 VALUES (?1, ?2, 0, ?3)",
            )?
            .execute((input.get_id(), rule.get_id(), *rule.get_type() as u8))?;
        Ok(())
    }
}

impl<'b> IoConn<'b> {
    fn new(conn: &'b mut TupConnection) -> Result<Self> {
        let s = Self { conn };
        Ok(s)
    }

    fn fetch_io(&self, child_id: u32, generation: Option<u32>) -> Result<Vec<(String, u8)>> {
        match generation {
            Some(generation) => self.conn.fetch_io_for_generation(child_id as _, generation),
            #[cfg(windows)]
            None => return Ok(Vec::new()),
            #[cfg(not(windows))]
            None => self.conn.fetch_io(child_id as _),
        }
        .wrap_err_with(|| format!("Could not read the I/O trace for process {child_id}"))
    }

    fn insert_trace(&self, root: &Path, evt_header: &EventHeader) -> Result<()> {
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
                self.conn.insert_trace(
                    file_path.as_str(),
                    process_id as _,
                    process_gen as _,
                    event_type as u8,
                    child_cnt as _,
                )?;
            }

            EventType::Open | EventType::Read | EventType::Write | EventType::Delete | EventType::MapFile => {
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

                        self.conn.insert_trace(
                            &rel_path.as_path().to_string_lossy().to_string(),
                            parent_process_id as _,
                            evt_header.get_parent_process_gen() as _,
                            event_type as u8,
                            child_cnt as _,
                        )?;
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
    mut tracker: TraceSession,
    poisoned: PoisonedState,
    mut proc_receivers: ProcReceivers,
    term_progress: &TermProgress,
) -> Result<()> {

    let mut process_checker = ProcessIOChecker::new(conn)?;
    let mut rule_generations = HashMap::new();

    let mut rules_to_verify = RulesToVerify {
        to_verify: Vec::new(),
    };
    let mut io_conn = IoConn::new(&mut io_conn)?;
    let mut children = std::collections::BTreeSet::new();
    let mut draining_trace = false;
    loop {
        proc_receivers.process_sel(
            &mut process_checker,
            &mut rules_to_verify,
            root,
            &mut rule_generations,
            &mut io_conn,
            &mut children,
            &poisoned,
        )?;
        thread::sleep(std::time::Duration::from_nanos(100));
        if proc_receivers.should_stop_trace() && !draining_trace {
            term_progress.println("Commands finished. Draining the file I/O trace...");
            term_progress.set_message("Draining file I/O");
            draining_trace = true;
        }
        if draining_trace && !proc_receivers.end_trace {
            term_progress.set_message(format!(
                "Draining file I/O ({} events queued)",
                proc_receivers.trace_receiver.len()
            ));
        }
        if poisoned.should_stop() || proc_receivers.should_stop_trace() || proc_receivers.end_trace {
            tracker.try_stop()?;
        }
        // Process exit can arrive before buffered file events.
        if proc_receivers.end_trace {
            term_progress.set_message("Verifying rule file I/O");
            for (child_id, rule_id, rule_name) in rules_to_verify.to_verify.drain(..) {
                let generation = rule_generations.get(&child_id).copied();
                let node = process_checker.fetch_node_by_id(rule_id)?;
                match verify_node_io(child_id, generation, &node, &rule_name, &io_conn, &mut process_checker) {
                    Ok(()) => process_checker
                        .mark_rule_succeeded(rule_id)
                        .wrap_err_with(|| format!("Could not mark rule {rule_id} ({rule_name}) as succeeded"))?,
                    Err(error) => poisoned.record_rule_failure(
                        term_progress,
                        &rule_name,
                        &format!(
                            "\nCommand exited successfully. Tuporc could not verify file I/O for rule {rule_id}, process {child_id}.\n{error:#}"
                        ),
                    ),
                }
            }
        }
        if poisoned.should_stop() || proc_receivers.is_empty() {
            break;
        }
        yield_now();
    }
    Ok(())
}

fn verify_node_io(
    ch_id: u32,
    generation: Option<u32>,
    node: &Node,
    node_name: &str,
    io_conn: &IoConn,
    process_checker: &mut ProcessIOChecker,
) -> Result<()> {
    let io_vec = io_conn.fetch_io(ch_id, generation)?;
    let node_id = node.get_id();
    let outs = process_checker
        .fetch_outputs(node_id as _)
        .wrap_err("Could not load declared outputs")?;
    if io_vec.is_empty() {
        let coverage = match generation {
            Some(generation) => format!(
                "The trace saw the rule process (generation {generation}) but captured no workspace file operations."
            ),
            None => "The trace contains no matching rule process start for this PID.".to_owned(),
        };
        let mut message = format!(
            "No workspace file I/O was recorded for process {ch_id} after the trace was drained. {coverage}"
        );
        let mut declared_outputs = outs.iter().filter(|output| output.get_type() != &Excluded).peekable();
        if declared_outputs.peek().is_some() {
            message.push_str("\nDeclared outputs:");
            for output in declared_outputs {
                message.push_str("\n  ");
                message.push_str(output.get_name());
                let state = match std::fs::metadata(output.get_name()).map(|metadata| metadata.is_file()) {
                    Ok(true) => " (exists on disk)",
                    Ok(false) => " (not a file on disk)",
                    Err(ref error) if error.kind() == std::io::ErrorKind::NotFound => " (missing on disk)",
                    Err(_) => "",
                };
                message.push_str(state);
            }
        }
        return Err(eyre!(message));
    };
    let unwritten_outputs = if node.get_type() == &RowType::Rule {
        outs.iter()
            .filter(|out| {
                out.get_type() != &Excluded
                    && !io_vec.iter().any(|(path, kind)| {
                        *kind == EventType::Write as u8 && same_workspace_path(path, out.get_name())
                    })
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let inps = process_checker
        .fetch_inputs(node_id as _)
        .wrap_err("Could not load declared inputs")?;
    let flags = process_checker
        .fetch_flags(node_id as _)
        .wrap_err("Could not load rule flags")?;
    let mut processed_io = std::collections::BTreeSet::new();
    for (file_node, ty) in io_vec.iter() {
        if !processed_io.insert((file_node.clone(), *ty)) {
            continue;
        }
        if is_input_access(*ty) {
            if input_matches_declared(&inps, &outs, file_node) {
                continue;
            }
            process_checker.record_observed_input(node, file_node, *ty)
                .wrap_err_with(|| format!("Could not record the observed input {file_node}"))?;
        } else if *ty == EventType::Write as u8 {
            // Tasks do not declare outputs. Any observed write from a Task is ignored
            if node.get_type() == &RowType::Task {
                //link_output_to_task(node_id, process_checker, file_node)?;
                continue;
            }
            // Rules must write their declared outputs only.
            if output_matches_declared(&outs, file_node) {
                continue;
            }
            return Err(eyre!(
                "File {} being written was not an output to rule {}",
                file_node,
                node_name
            ));
        }
    }
    for inp in inps.iter() {
        let fname = inp.get_name();
        if declared_matches_input(&io_vec, fname) {
            continue;
        }
        if flags.contains('*') {
            eprintln!(
                "Proc:{} file {} was not read by rule {}",
                ch_id, fname, node_name
            );
        }
    }
    for output in unwritten_outputs {
        let path = output.get_name();
        if io_vec.iter().any(|(mapped_path, kind)| {
            *kind == EventType::MapFile as u8 && same_workspace_path(mapped_path, path)
        }) {
            eprintln!("Proc:{ch_id} Rule {node_name} mapped {path}, but no write was recorded");
        } else {
            eprintln!("Proc:{ch_id} No write was recorded for {path} by rule {node_name}");
        }
    }
    Ok(())
}

fn same_workspace_path(left: &str, right: &str) -> bool {
    let left = Path::new(left);
    let right = Path::new(right);
    left.strip_prefix(".").unwrap_or(left) == right.strip_prefix(".").unwrap_or(right)
}

fn is_input_access(event_type: u8) -> bool {
    event_type == EventType::Read as u8
        || event_type == EventType::Open as u8
        || event_type == EventType::MapFile as u8
}

fn declared_matches_input(io_vec: &Vec<(String, u8)>, name: &str) -> bool {
    for (node, ty) in io_vec.iter() {
        if is_input_access(*ty) && same_workspace_path(node, name) {
            return true;
        }
    }
    false
}

fn output_matches_declared(outs: &Vec<Node>, file_node_name: &String) -> bool {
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

fn input_matches_declared(inps: &Vec<Node>, outs: &Vec<Node>, file_node: &String) -> bool {
    for inp in inps.iter().chain(outs.iter()) {
        if *inp.get_type() == RowType::Dir
            || *inp.get_type() == RowType::Group
            || *inp.get_type() == RowType::Env
            || *inp.get_type() == RowType::DirGen
        {
            continue;
        }
        if same_workspace_path(inp.get_name(), file_node) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod execution_progress_tests {
    use super::*;

    fn run_rule(
        command: &str,
        display: &str,
        verbose: bool,
    ) -> (PoisonedState, TermProgress, Vec<u32>, Vec<u32>) {
        let rule = Node::new_rule(1, 1, command.to_owned(), display.to_owned(), String::new(), 1);
        let progress = TermProgress::new("test");
        progress.set_main_len(1, "Executing rules");
        let poisoned = PoisonedState::new(false);
        let (sender, _receiver) = crossbeam::channel::unbounded();
        let mut children = Vec::new();
        execute_rule(&rule, Path::new("."), &sender, &mut children, verbose).unwrap();
        let (finished, failed) = wait_for_children(
            poisoned.clone(),
            children.pop().unwrap(),
            &progress,
            &Duration::from_secs(30),
        );
        (poisoned, progress, finished, failed)
    }

    #[test]
    fn successful_rule_advances_overall_progress() {
        let (poisoned, progress, finished, failed) = run_rule("echo rule-output", "compile", false);
        assert_eq!(finished.len(), 1);
        assert!(failed.is_empty());
        assert_eq!(progress.get_main().position(), 1);
        assert!(poisoned.take_errors().is_none());
    }

    #[test]
    fn drains_large_stdout_and_stderr_without_blocking() {
        let command = "i=0; while [ $i -lt 4000 ]; do \
            echo 0123456789012345678901234567890123456789; \
            echo 0123456789012345678901234567890123456789 >&2; \
            i=$((i + 1)); done";
        let (poisoned, progress, finished, failed) = run_rule(command, "large output", false);
        assert_eq!(finished.len(), 1);
        assert!(failed.is_empty());
        assert_eq!(progress.get_main().position(), 1);
        assert!(poisoned.take_errors().is_none());
    }

    #[test]
    fn failed_rule_uses_display_text_and_only_adds_the_command_in_verbose_mode() {
        for verbose in [false, true] {
            let (poisoned, progress, finished, failed) =
                run_rule("echo diagnostic >&2; exit 7", "compile", verbose);
            assert!(finished.is_empty());
            assert_eq!(failed.len(), 1);
            assert_eq!(progress.get_main().position(), 1);
            let error = poisoned.take_errors().unwrap().to_string();
            assert!(error.contains("compile Fail"));
            assert!(error.contains("stderr:\ndiagnostic"));
            assert!(error.contains("exited with"));
            assert_eq!(error.contains("echo diagnostic >&2; exit 7"), verbose);
        }
    }

    #[test]
    fn timeout_reports_the_configured_duration_and_command() {
        let command = "while :; do :; done";
        let rule = Node::new_rule(1, 1, command.to_owned(), String::new(), String::new(), 1);
        let progress = TermProgress::new("test");
        progress.set_main_len(1, "Executing rules");
        let poisoned = PoisonedState::new(false);
        let (sender, _receiver) = crossbeam::channel::unbounded();
        let mut children = Vec::new();
        execute_rule(&rule, Path::new("."), &sender, &mut children, false).unwrap();
        let (finished, failed) = wait_for_children(
            poisoned.clone(),
            children.pop().unwrap(),
            &progress,
            &Duration::from_millis(50),
        );
        assert!(finished.is_empty());
        assert_eq!(failed.len(), 1);
        assert_eq!(progress.get_main().position(), 1);
        let error = poisoned.take_errors().unwrap().to_string();
        assert!(error.contains("timed out"));
        assert!(error.contains(command));
    }

    #[test]
    fn cyclic_observations_are_discarded_but_declared_cycles_fail() {
        let pool = TupConnectionPool::new(":memory:", 1);
        pool.get().unwrap().execute_batch(
            "CREATE TABLE NormalLink (
                from_id INTEGER, to_id INTEGER, is_sticky INTEGER, to_type INTEGER, srcid INTEGER
             );
             CREATE VIEW LiveNormalLink AS SELECT * FROM NormalLink;
             INSERT INTO NormalLink VALUES (1, 2, 1, 4, 99), (3, 4, 1, 4, 99),
                                           (2, 3, 0, 1, 99), (4, 1, 0, 1, NULL),
                                           (5, 3, 0, 1, NULL);",
        ).unwrap();

        let progress = TermProgress::new("test");
        let (graph, ids) = prepare_for_execution(pool.clone(), &progress).unwrap();
        assert!(graph.contains_transitive_dependency(ids.get_by_left(&1).unwrap(), ids.get_by_left(&4).unwrap()));
        assert!(graph.contains_dependency(ids.get_by_left(&5).unwrap(), ids.get_by_left(&3).unwrap()));
        let conn = pool.get().unwrap();
        let stale_exists: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=4 AND to_id=1)",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(!stale_exists);
        conn.execute("INSERT INTO NormalLink VALUES (4, 1, 0, 1, 99)", []).unwrap();
        drop(conn);

        let error = prepare_for_execution(pool, &progress).unwrap_err();
        assert!(error.to_string().contains("would form a cycle"));
    }

    #[test]
    fn trace_ingest_commits_a_bounded_batch() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let mut trace_db = pool.get().unwrap();
        trace_db.execute_batch(
            "CREATE TABLE DynIO (path TEXT, pid INTEGER, gen INTEGER, typ INTEGER, childcnt INTEGER);",
        ).unwrap();
        let mut io = IoConn::new(&mut trace_db).unwrap();
        let (sender, receiver) = crossbeam::channel::unbounded();
        let proc = ProcReceivers::new(crossbeam::channel::never(), receiver, crossbeam::channel::never());
        let root = std::env::temp_dir();
        let path = root.join("sample.h").to_string_lossy().into_owned();
        let id = 1234_i64 << 32;
        sender
            .send(EventHeader::new(id, id, EventType::ProcessCreation, String::new(), 0))
            .unwrap();
        for _ in 0..600 {
            sender.send(EventHeader::new(id, id, EventType::Read, path.clone(), 0)).unwrap();
        }
        sender
            .send(EventHeader::new(id + 1, 5678_i64 << 32, EventType::ProcessCreation, String::new(), 0))
            .unwrap();
        let mut generations = HashMap::new();
        for (stored, pending) in [(511, 90), (600, 0)] {
            let mut select = Select::new();
            select.recv(&proc.trace_receiver);
            assert!(!proc.handle_trace(select.select(), &root, &mut generations, &mut io).unwrap());
            assert_eq!(io.conn.fetch_io_for_generation(1234, 0).unwrap().len(), stored);
            assert_eq!(proc.trace_receiver.len(), pending);
            assert!(io.conn.is_autocommit());
            assert_eq!(generations.get(&1234), Some(&0));
        }
    }

    #[test]
    fn rule_trace_uses_its_own_pid_generation() {
        let pool = TupConnectionPool::new(":memory:", 2);
        let mut trace_db = pool.get().unwrap();
        trace_db
            .execute_batch("CREATE TABLE DynIO (path TEXT, pid INTEGER, gen INTEGER, typ INTEGER);")
            .unwrap();
        let mut rule_db = pool.get().unwrap();
        let gen_file = RowType::GenF as u8;
        let rule_type = RowType::Rule as u8;
        let file_type = RowType::File as u8;
        rule_db
            .execute_batch(&format!(
                "CREATE TABLE LiveNode (id INTEGER, dir INTEGER, type INTEGER, name TEXT, mtime_ns INTEGER, srcid INTEGER, flags TEXT);
                 CREATE TABLE DirPathBuf (id INTEGER, name TEXT);
                 CREATE TABLE NodeType (type_index INTEGER, type TEXT, class TEXT);
                 CREATE TABLE LiveNormalLink (from_id INTEGER, to_id INTEGER);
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
                 INSERT INTO LiveNormalLink VALUES (42, 46);
                 INSERT INTO NormalLink (from_id, to_id, is_sticky, to_type, srcid) VALUES (42, 46, 1, {exclusion_type}, 1);",
                exclusion_type = Excluded as u8,
            ))
            .unwrap();
        let rule = Node::new_rule(42, 1, "link".into(), "Link library".into(), String::new(), 1);
        let io_conn = IoConn::new(&mut trace_db).unwrap();
        let mut checker = ProcessIOChecker::new(&mut rule_db).unwrap();

        let error = verify_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut checker)
            .unwrap_err()
            .to_string();

        assert!(error.contains("No workspace file I/O was recorded for process 1234"));
        assert!(error.contains("after the trace was drained"));
        assert!(error.contains("Declared outputs:\n  ./lib/sample.lib"));
        assert!(error.contains("generation 0"));

        io_conn.conn.execute(
            "INSERT INTO DynIO VALUES ('', 1234, 0, ?)",
            [EventType::ProcessCreation as u8],
        ).unwrap();
        let error = verify_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut checker)
            .unwrap_err().to_string();
        assert!(error.contains("saw the rule process"));

        io_conn
            .conn
            .execute(
                "INSERT INTO DynIO VALUES ('./lib/sample.lib', 1234, 0, ?)",
                [EventType::Write as u8],
            )
            .unwrap();
        #[cfg(windows)]
        let header = r"lib\sample.h";
        #[cfg(not(windows))]
        let header = "lib/sample.h";
        io_conn
            .conn
            .execute(
                "INSERT INTO DynIO VALUES (?, 1234, 0, ?)",
                (header, EventType::MapFile as u8),
            )
            .unwrap();
        let outputs = checker.fetch_outputs(42).unwrap();
        assert!(output_matches_declared(&outputs, &r"lib\sample.exp".to_owned()));
        assert!(!output_matches_declared(&outputs, &"other/sample.exp".to_owned()));
        assert!(!output_matches_declared(&outputs, &"lib/sampleXexp".to_owned()));
        io_conn.conn.execute(
            "INSERT INTO DynIO VALUES ('lib/sample.exp', 1234, 0, ?)",
            [EventType::Write as u8],
        ).unwrap();
        // A later process reused the PID. Its events must stay out of this rule.
        io_conn.conn.execute(
            "INSERT INTO DynIO VALUES ('./unrelated.obj', 1234, 1, ?)",
            [EventType::Write as u8],
        ).unwrap();
        io_conn.conn.execute(
            "INSERT INTO DynIO VALUES ('', 1234, 2, ?)",
            [EventType::ProcessCreation as u8],
        ).unwrap();
        verify_node_io(1234, Some(0), &rule, "Link library", &io_conn, &mut checker).unwrap();
        #[cfg(windows)]
        assert!(verify_node_io(1234, None, &rule, "Link library", &io_conn, &mut checker)
            .unwrap_err().to_string().contains("no matching rule process start"));
        checker.record_observed_input(&rule, "./lib/other.lib", EventType::Open as u8).unwrap();
        let generated_link: bool = checker.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=45 AND to_id=42)",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(!generated_link);
        checker.conn.delete_stale_links(1, 1).unwrap();
        let dependency = checker
            .conn
            .query_row(
                "SELECT from_id, to_id, srcid FROM NormalLink",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?)),
            )
            .unwrap();
        assert_eq!(dependency, (44, 42, None));
        checker.record_observed_input(&rule, "./lib/other.lib", EventType::Read as u8).unwrap();
        let generated_link: bool = checker.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM NormalLink WHERE from_id=45 AND to_id=42)",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(generated_link);
    }

    #[test]
    fn output_write_lookup_reads_past_open_records_and_normalizes_paths() {
        let pool = TupConnectionPool::new(":memory:", 1);
        let trace_db = pool.get().unwrap();
        #[cfg(windows)]
        let output = r"lib\sample.obj";
        #[cfg(not(windows))]
        let output = "lib/sample.obj";
        trace_db.execute_batch("CREATE TABLE DynIO (path TEXT, pid INTEGER, gen INTEGER, typ INTEGER);").unwrap();
        for (path, gen, kind) in [
            ("stale.obj", 0, EventType::Write),
            (output, 1, EventType::Open),
            (output, 1, EventType::Write),
            (output, 1, EventType::Write),
        ] {
            trace_db.execute("INSERT INTO DynIO VALUES (?, 1234, ?, ?)", (path, gen, kind as u8)).unwrap();
        }
        let paths = trace_db.fetch_io_paths(1234, EventType::Write as u8).unwrap();
        assert_eq!(paths, [output]);
        assert!(same_workspace_path(&paths[0], "./lib/sample.obj"));
    }

    #[test]
    fn failure_summary_includes_every_recorded_rule_even_when_stopping_early() {
        for keep_going in [false, true] {
            let progress = TermProgress::new("test");
            let poisoned = PoisonedState::new(keep_going);
            let output = clean_rule_output(b"\x1b[31mcompiler diagnostic\x1b[0m\r\nnext\r\x1b[2Klast");
            assert_eq!(output, "compiler diagnostic\nnext\nlast");
            let details = format_rule_failure(
                Path::new("src"),
                &format!("\nstderr:\n{output}"),
                "exited with status 1",
            );
            poisoned.record_rule_failure(&progress, "compile", &details);
            poisoned.record_rule_failure(&progress, "link", "\nmissing library");
            let summary = poisoned.take_errors().unwrap().to_string();
            for expected in [
                "Build failed (2 errors)",
                "compile Fail",
                "Working directory: src",
                "compiler diagnostic",
                "status 1\n\nlink Fail\nmissing library",
            ] {
                assert!(summary.contains(expected), "{summary}");
            }
            assert_eq!(poisoned.poisoned.load(Ordering::Relaxed), !keep_going);
        }
    }
}
