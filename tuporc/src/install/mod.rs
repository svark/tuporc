mod copy;
mod definitions;
mod manifest;
mod trace;
pub(crate) use definitions::{protect_manifests, reconcile};
pub(crate) use trace::run as trace_command;
#[cfg(test)]
mod tests;

use crate::execute::ExecOptions;
use bimap::BiHashMap;
use eyre::{bail, eyre, Result, WrapErr};
use incremental_topo::{IncrementalTopo, Node as Vertex};
use rusqlite::{Connection, OptionalExtension};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use tupdb::db::{Node, TupConnectionPool};
use tupdb::install_definitions::Tupinstall_definitionsSql;
use tupdb::install_manifest::Tupinstall_manifestSql;
use tupdb::install_plan::Tupinstall_planSql;
use tupdb::queries::LibSqlQueries;
use xxhash_rust::xxh3::Xxh3;

fn collect_rows<T>(
    query: impl FnOnce(
        &mut dyn FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<()>,
    ) -> rusqlite::Result<()>,
    mut read: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut result = Vec::new();
    query(&mut |row| {
        result.push(read(row)?);
        Ok(())
    })?;
    Ok(result)
}

fn slash(path: &Path) -> Result<String> {
    let path = path.strip_prefix(".").unwrap_or(path);
    let text = path
        .to_str()
        .ok_or_else(|| eyre!("Non-UTF8 install path {path:?}"))?;
    Ok(if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.to_owned()
    })
}

fn field(hash: &mut Xxh3, value: &[u8]) {
    hash.update(&(value.len() as u64).to_le_bytes());
    hash.update(value);
}

fn fingerprint(
    dir: &str,
    text: &str,
    quiet: bool,
    ignore: bool,
    env: &BTreeMap<String, String>,
) -> String {
    let mut hash = Xxh3::new();
    let shell = tupcompat::shell(text);
    for value in ["defineinstall-v1", dir, text] {
        field(&mut hash, value.as_bytes());
    }
    field(&mut hash, &[quiet.into(), ignore.into()]);
    for value in std::iter::once(shell.get_program()).chain(shell.get_args()) {
        field(&mut hash, value.as_encoded_bytes());
    }
    for (key, value) in env {
        field(&mut hash, key.as_bytes());
        field(&mut hash, value.as_bytes());
    }
    format!("{:016x}", hash.digest())
}

pub(crate) struct Command {
    id: i64,
    task: i64,
    dir: String,
    label: String,
    text: String,
    quiet: bool,
    ignore: bool,
    env: BTreeMap<String, String>,
    fingerprint: String,
    copy: Option<copy::Copy>,
}

#[derive(Default)]
pub(crate) struct Plan {
    commands: HashMap<i64, Command>,
    // A task node represents completion, including for empty ordering points.
    anchors: HashMap<i64, String>,
    predecessors: HashMap<i64, Vec<i64>>,
    pub edges: Vec<(i32, i32)>,
    order: HashMap<i64, (String, String, i64)>,
    install_nodes: BTreeSet<i64>,
    retired: bool,
}

impl Plan {
    pub fn present(&self) -> bool {
        !self.anchors.is_empty() || self.retired
    }
    // Build-only selection needs the phase boundary, but no recipes or watches.
    pub fn build_only(db: &Connection) -> Result<Self> {
        let install_nodes = collect_rows(
            |f| db.for_each_install_graph_node(f),
            |r| r.get(0),
        )?;
        Ok(Self {
            install_nodes: install_nodes.into_iter().collect(),
            ..Self::default()
        })
    }

    pub fn load(db: &Connection) -> Result<Self> {
        let mut plan = Self::default();
        plan.retired = db.has_retired_install_work(|r| r.get(0))?;
        let tasks = collect_rows(
            |f| db.for_each_active_install_task(f),
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )?;
        for (task, dir, name, source) in tasks {
            let deps = collect_rows(
                |f| db.for_each_bound_install_predecessor(task, f),
                |r| r.get::<_, i64>(0),
            )?;
            let env: BTreeMap<String, String> = collect_rows(
                |f| db.for_each_install_env_key(task, f),
                |r| {
                    let key: String = r.get(0)?;
                    let value = std::env::var(&key).unwrap_or_default();
                    Ok((key, value))
                },
            )?
            .into_iter()
            .collect();
            let commands = collect_rows(
                |f| db.for_each_planned_install_command(task, f),
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, u32>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, bool>(4)?,
                        r.get::<_, bool>(5)?,
                    ))
                },
            )?;
            let mut before = deps.clone();
            for (id, ordinal, line, text, quiet, ignore) in commands {
                plan.order.insert(id, (dir.clone(), name.clone(), ordinal));
                let fingerprint = fingerprint(&dir, &text, quiet, ignore, &env);
                let copy = copy::Copy::parse(&text)
                    .wrap_err_with(|| format!("Install mapping in {source}:{line}"))?;
                plan.commands.insert(
                    id,
                    Command {
                        id,
                        task,
                        dir: dir.clone(),
                        label: format!("{name} #{id} ({source}:{line})"),
                        text,
                        quiet,
                        ignore,
                        env: env.clone(),
                        fingerprint,
                        copy,
                    },
                );
                for prev in before {
                    plan.edges.push((prev as i32, id as i32));
                }
                before = vec![id];
            }
            for prev in before {
                plan.edges.push((prev as i32, task as i32));
            }
            plan.anchors.insert(task, format!("{dir}::{name}"));
            plan.order.insert(task, (dir, name, i64::MAX));
            plan.predecessors.insert(task, deps);
        }
        if plan.present() {
            plan.install_nodes = collect_rows(
                |f| db.for_each_static_install_rule(f),
                |r| r.get(0),
            )?
            .into_iter()
            .collect();
        }
        // Include newly declared products of a watched tree before selecting build rules.
        if !plan.commands.is_empty() {
            let products = collect_rows(
                |f| db.for_each_generated_product(f),
                |r| Ok((r.get::<_, i32>(0)?, r.get::<_, String>(1)?)),
            )?;
            let watches = collect_rows(
                |f| db.for_each_install_consumed_path(f),
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )?;
            let mut consumers = HashMap::<PathBuf, Vec<i32>>::new();
            for (cmd, path) in watches {
                if plan.commands.contains_key(&cmd) {
                    consumers.entry(path.into()).or_default().push(cmd as i32);
                }
            }
            for (id, command) in &plan.commands {
                if let Some(copy) = &command.copy {
                    consumers.entry(copy.input_root().to_owned()).or_default().push(*id as i32);
                }
            }
            for (producer, output) in products {
                let path = Path::new(&output);
                for ancestor in path.strip_prefix(".").unwrap_or(path).ancestors() {
                    if let Some(commands) = consumers.get(ancestor) {
                        for &cmd in commands {
                            if producer != cmd && plan.commands[&(cmd as i64)].copy.as_ref()
                                .is_none_or(|copy| copy.consumes(path.strip_prefix(".").unwrap_or(path)))
                            {
                                plan.edges.push((producer, cmd));
                            }
                        }
                    }
                }
            }
            plan.edges.sort_unstable();
            plan.edges.dedup();
        }
        Ok(plan)
    }

    pub fn contains(&self, id: i64) -> bool {
        self.order.contains_key(&id) || self.install_nodes.contains(&id)
    }

    pub fn validate_build(
        &self,
        rules: &[Node],
        dag: &IncrementalTopo,
        nodes: &BiHashMap<i32, Vertex>,
    ) -> Result<()> {
        if !self.install_nodes.is_empty() {
            let builds = rules.iter().map(Node::get_id).collect();
            Self::dependencies(&self.install_nodes, &builds, dag, nodes)?;
        }
        Ok(())
    }

    fn dependencies(
        work: &BTreeSet<i64>,
        builds: &HashSet<i64>,
        dag: &IncrementalTopo,
        nodes: &BiHashMap<i32, Vertex>,
    ) -> Result<HashMap<i64, HashSet<i64>>> {
        let mut deps: HashMap<i64, HashSet<i64>> = HashMap::new();
        for &id in work {
            let Some(n) = nodes.get_by_left(&(id as i32)) else {
                continue;
            };
            for (_, v) in dag.descendants_unsorted(n)? {
                let child = *nodes.get_by_right(&v).unwrap() as i64;
                if builds.contains(&child) {
                    bail!("Regular rule {child} depends on install command {id}");
                }
                if work.contains(&child) {
                    deps.entry(child).or_default().insert(id);
                }
            }
        }
        Ok(deps)
    }

    pub fn run(
        &self,
        pool: &TupConnectionPool,
        root: &Path,
        targets: &[String],
        opts: &ExecOptions,
        dag: &IncrementalTopo,
        nodes: &BiHashMap<i32, Vertex>,
        selected: impl Fn(i64) -> bool,
        rules: Vec<Node>,
        mut run_static: impl FnMut(Vec<Node>) -> Result<()>,
        mut run_command: impl FnMut(
            &Path,
            &ignore::gitignore::Gitignore,
            &Command,
            &ExecOptions,
            &Connection,
        ) -> Result<(std::process::ExitStatus, trace::Observations)>,
    ) -> Result<()> {
        let mut regular = Vec::new();
        let mut copies = HashMap::new();
        for node in rules {
            if node.get_flags().contains(tupparser::INSTALL_FLAG) {
                copies.insert(node.get_id(), node);
            } else {
                regular.push(node);
            }
        }
        let mut work: BTreeSet<_> = self
            .order
            .keys()
            .copied()
            .filter(|&id| selected(id))
            .chain(self.install_nodes.iter().copied().filter(|&id| selected(id)))
            .collect();
        let db = pool.get()?;
        let builds: HashSet<_> = collect_rows(
            |f| db.for_each_regular_build_rule(f),
            |r| r.get::<_, i64>(0),
        )?
        .into_iter()
        .collect();
        drop(db);
        let deps = Self::dependencies(&work, &builds, dag, nodes)?;
        if !regular.is_empty() {
            run_static(regular)?;
        }
        let mut checks = manifest::Checks::new(root)?;
        let mut failed = HashSet::new();
        let mut incomplete = HashSet::new();
        let mut ran = HashSet::new();
        let mut executed = Vec::new();
        let mut errors = Vec::new();
        let mut install_started = false;
        while !work.is_empty() {
            if crate::parse::cancel_flag().load(std::sync::atomic::Ordering::Relaxed) {
                bail!("Install cancelled");
            }
            let id = work
                .iter()
                .filter(|id| {
                    deps.get(*id)
                        .is_none_or(|p| p.iter().all(|v| !work.contains(v)))
                })
                .min_by_key(|id| self.order.get(*id))
                .copied()
                .ok_or_else(|| eyre!("Cyclic install dependencies"))?;
            work.remove(&id);
            if !install_started {
                crate::build_log::stdout(format_args!("Checking installation"));
                install_started = true;
            }
            let task = self.commands.get(&id).map_or(id, |c| c.task);
            let blocked = deps.get(&id).is_some_and(|p| !p.is_disjoint(&failed))
                || self
                    .predecessors
                    .get(&task)
                    .is_some_and(|p| p.iter().any(|i| incomplete.contains(i)));
            if blocked {
                failed.insert(id);
                errors.push(format!(
                    "Install {} blocked by a failed predecessor",
                    self.anchors
                        .get(&task)
                        .map(String::as_str)
                        .unwrap_or("copy")
                ));
                continue;
            }
            if self.anchors.contains_key(&id) {
                if incomplete.contains(&id) {
                    crate::build_log::stderr(format_args!(
                        "Incomplete install task {}",
                        self.anchors[&id]
                    ));
                }
                if self.predecessors[&id].iter().any(|p| ran.contains(p)) {
                    ran.insert(id);
                }
                continue;
            }
            let result = if let Some(command) = self.commands.get(&id) {
                let db = pool.get()?;
                let forced = self.predecessors[&task].iter().any(|p| ran.contains(p));
                checks
                    .execute(&db, command, forced, |ignore| {
                        run_command(root, ignore, command, opts, &db)
                    })
                    .map(|outcome| {
                        if outcome != manifest::Outcome::Clean {
                            ran.insert(task);
                        }
                        match outcome {
                            manifest::Outcome::Published => executed.push(id),
                            manifest::Outcome::Incomplete => {
                                incomplete.insert(task);
                            }
                            _ => {}
                        }
                    })
            } else {
                // A discovered producer can invalidate a previously clean declared copy.
                let copy = match copies.remove(&id) {
                    Some(copy) => copy,
                    None => {
                        let db = pool.get()?;
                        if !db.is_install_rule_modified(id, |r| r.get(0))? {
                            continue;
                        }
                        let Some(rule) = db
                            .fetch_rules_to_run()?
                            .into_iter()
                            .find(|r| r.get_id() == id)
                        else {
                            continue;
                        };
                        rule
                    }
                };
                run_static(vec![copy]).map(|_| checks.refresh())
            };
            if let Err(err) = result {
                failed.insert(id);
                if !opts.keep_going {
                    return Err(err);
                }
                errors.push(format!("{err:#}"));
            }
        }
        let db = pool.get()?;
        checks.refresh();
        for id in executed {
            if let Some(reason) = checks.reason(&db, &self.commands[&id])? {
                db.mark_install_command_dirty(id, &reason)?;
                errors.push(format!(
                    "{} invalidated after execution: {reason}. Add an explicit install predecessor",
                    self.commands[&id].label
                ));
            }
        }
        if !errors.is_empty() {
            bail!("{}", errors.join("\n"));
        }
        if incomplete.is_empty() {
            checks.cleanup(&db, targets)?;
        }
        if opts.verbose {
            checks.summary();
        }
        Ok(())
    }
}
