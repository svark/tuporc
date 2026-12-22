use super::*;
use std::fs;
use std::time::{Instant, SystemTime};
use trace::Observations;
use tupdb::inserts::LibSqlInserts;
use walkdir::WalkDir;

#[derive(PartialEq, Debug)]
pub(super) enum Outcome {
    Clean,
    Published,
    Incomplete,
}

struct Claims {
    adopted: HashSet<String>,
    transfers: HashMap<String, (i64, i64)>,
}

pub(super) struct Checks<'a> {
    pub(super) root: &'a Path,
    ignore: ignore::gitignore::Gitignore,
    digests: HashMap<String, String>,
    run: usize,
    refreshed: usize,
    claimed: usize,
    preserved: usize,
    removed: usize,
}

#[derive(Eq, PartialEq, Clone)]
pub(super) struct Stamp(pub(super) bool, u64, SystemTime);
pub(super) type Snapshot = BTreeMap<String, Stamp>;

impl Stamp {
    pub(super) fn from_path(path: &Path) -> Result<Self> {
        Self::from_metadata(&path.metadata()?)
    }
    pub(super) fn from_metadata(meta: &fs::Metadata) -> Result<Self> {
        Ok(Self(meta.is_dir(), meta.len(), meta.modified()?))
    }
}

pub(super) fn linked(m: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return true;
        }
    }
    m.file_type().is_symlink()
}

// Reject aliases at every component, including Windows directory junctions.
pub(super) fn safe(root: &Path, path: &str) -> Result<PathBuf> {
    let mut current = root.to_owned();
    for part in Path::new(path).components() {
        let std::path::Component::Normal(p) = part else {
            bail!("Unsafe install path {path}")
        };
        if p.eq_ignore_ascii_case(".tup") || p.eq_ignore_ascii_case(".git") {
            bail!("Cannot manage workspace metadata: {path}");
        }
        current.push(p);
        match current.symlink_metadata() {
            Ok(m) if linked(&m) => bail!("Install path crosses a link: {path}"),
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    Ok(current)
}

// Read-only mapping for explicit copy inputs. The root scanner already
// indexes top-level directory aliases under their workspace names.
pub(super) fn input_path(root: &Path, path: &str) -> Result<PathBuf> {
    let mut parts = Path::new(path).components();
    let Some(std::path::Component::Normal(name)) = parts.next() else {
        return safe(root, path);
    };
    let first = root.join(name);
    if first.symlink_metadata().is_ok_and(|meta| linked(&meta)) && first.is_dir() {
        // Preserve the logical alias in the database, but inspect descendants
        // from the resolved directory without following additional links.
        if name.eq_ignore_ascii_case(".git") || name.eq_ignore_ascii_case(".tup") {
            bail!("Cannot read workspace metadata through install-copy");
        }
        let base = first.canonicalize()?;
        let canonical = root.canonicalize()?;
        if base.starts_with(canonical.join(".git")) || base.starts_with(canonical.join(".tup")) {
            bail!("Install input alias points at workspace metadata: {path}");
        }
        return safe(&base, &slash(parts.as_path())?);
    }
    safe(root, path)
}

fn signature(root: &Path, path: &str) -> Result<String> {
    file_signature(safe(root, path)?, path)
}

fn input_signature(root: &Path, path: &str) -> Result<String> {
    file_signature(input_path(root, path)?, path)
}

fn file_signature(absolute: PathBuf, path: &str) -> Result<String> {
    if !absolute.try_exists()? {
        return Ok("missing".into());
    }
    if absolute.is_dir() {
        return Ok("directory".into());
    }
    if !absolute.is_file() {
        bail!("Unsupported install file type {path}");
    }
    Ok(tupparser::transform::compute_hash(absolute)?)
}

fn child(db: &Connection, parent: i64, name: &str) -> Result<Option<(i64, i64, Option<i64>)>> {
    let result = if cfg!(windows) {
        db.find_install_child_nocase(parent, name, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    } else {
        db.find_install_child(parent, name, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    };
    Ok(result.optional()?)
}

fn existing(db: &Connection, path: &str) -> Result<Option<(i64, i64, Option<i64>)>> {
    let mut parent = 1;
    let mut found = None;
    for part in path.split('/').filter(|p| !p.is_empty()) {
        found = child(db, parent, part)?;
        let Some((id, _, _)) = found else {
            return Ok(None);
        };
        parent = id;
    }
    Ok(found)
}

fn check_input_order(db: &Connection, c: &Command, path: &str) -> Result<()> {
    crate::execute::check_input_order(db, c.id, &c.label, path)?;
    let Some((_, 4, Some(writer))) = existing(db, path)? else {
        return Ok(());
    };
    if writer == c.id {
        return Ok(());
    }
    let producer = db
        .prepare_cached(
            "SELECT t.name, w.task, w.ordinal FROM InstallCommand w
             JOIN InstallTask t ON t.id = w.task
             WHERE w.id = ?1 AND w.state != 'retired' AND t.active",
        )?
        .query_row([writer], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .optional()?;
    if let Some((name, task, ordinal)) = producer {
        let ordered: bool = db
            .prepare_cached(
                "WITH RECURSIVE deps(id) AS (
                    SELECT predecessor FROM InstallPredecessor WHERE task = ?1
                    UNION
                    SELECT p.predecessor FROM InstallPredecessor p JOIN deps ON p.task = deps.id
                 )
                 SELECT CASE WHEN ?1 = ?2 THEN ordinal > ?3
                             ELSE EXISTS(SELECT 1 FROM deps WHERE id = ?2) END
                 FROM InstallCommand WHERE id = ?4",
            )?
            .query_row((c.task, task, ordinal, c.id), |r| r.get(0))?;
        if !ordered {
            let fix = if task == c.task {
                "Move the producing command before the reader"
            } else {
                "Declare the producing task as an install predecessor"
            };
            bail!(
                "Missing dependency: {} reads {path} from install task {name} #{writer}. {fix}",
                c.label
            );
        }
    } else if c.copy.is_none() && db.query_row(
        "SELECT EXISTS(SELECT 1 FROM LiveNode WHERE id = ?1 AND type = 1 AND instr(flags, 'i') > 0)",
        [writer],
        |row| row.get::<_, bool>(0),
    )? {
        bail!(
            "Missing dependency: {} reads {path} from install rule {writer}. \
             Declare an explicit install input",
            c.label
        );
    }
    Ok(())
}

// Insert missing path components only after a real object has been verified.
// In particular, never replace an input's original producer.
fn materialize(
    db: &Connection,
    root: &Path,
    path: &str,
    output: Option<(i64, &str)>,
) -> Result<i64> {
    let mut parent = 1;
    let mut prefix = PathBuf::new();
    for part in path.split('/').filter(|p| !p.is_empty()) {
        prefix.push(part);
        let meta = crate::scan::Metadata::from_path(root.join(&prefix).as_path())?;
        let dir = meta.is_dir();
        let kind = match (dir, output.is_some()) {
            (true, true) => 7,
            (true, false) => 2,
            (false, true) => 4,
            (false, false) => 0,
        };
        let (id, ty) = if let Some((id, ty, _)) = child(db, parent, part)? {
            (id, ty)
        } else {
            let id = db.insert_install_path_node(
                parent,
                part,
                kind,
                meta.file_mtime(),
                output.map(|(owner, _)| owner).filter(|_| !dir),
            )?;
            (id, kind)
        };
        if dir {
            if !matches!(ty, 2 | 7) {
                bail!("Expected directory at {prefix:?}");
            }
            db.insert_into_dirpathuf(id, parent, &format!("./{}", slash(&prefix)?))?;
        } else if let Some((command, signature)) = output {
            db.claim_install_path_node(id, command, meta.file_mtime())?;
            db.upsert_node_sha(id, signature)?;
            db.delete_install_change(id)?;
        } else if !matches!(ty, 0 | 4 | 5) {
            bail!("Invalid install input {path}");
        }
        parent = id;
    }
    Ok(parent)
}

fn edge(db: &Connection, from: i64, to: i64, kind: i64) -> Result<()> {
    let cycle = db.install_edge_would_cycle(from, to, |r| r.get(0))?;
    if cycle {
        bail!("Cyclic install dependency {from} -> {to}");
    }
    db.insert_install_edge(from, to, kind)?;
    Ok(())
}

pub(super) fn outputs(db: &Connection, id: i64) -> Result<Vec<(String, String, String, i64)>> {
    collect_rows(
        |f| db.for_each_install_output(id, f),
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )
}

impl<'a> Checks<'a> {
    pub fn new(root: &'a Path) -> Result<Self> {
        Ok(Self {
            root,
            ignore: crate::scan::build_ignore(root)?,
            digests: HashMap::new(),
            run: 0,
            refreshed: 0,
            claimed: 0,
            preserved: 0,
            removed: 0,
        })
    }
    pub fn refresh(&mut self) {
        self.digests.clear();
    }
    pub fn summary(&self) {
        crate::build_log::stdout(format_args!("Install: {} commands run, {} watches refreshed, {} files claimed, {} preserved, {} removed",self.run,self.refreshed,self.claimed,self.preserved,self.removed));
    }
    pub(super) fn inventory(&self, dir: &str) -> Result<Snapshot> {
        let base = input_path(self.root, dir)?;
        let mut result = BTreeMap::new();
        if !base.try_exists()? {
            return Ok(result);
        }
        let walk = WalkDir::new(&base)
            .follow_links(false)
            .into_iter()
            .filter_entry(|e| {
                e.depth() == 0
                    || (!e.file_type().is_symlink()
                        && !self
                            .ignore
                            .matched_path_or_any_parents(
                                Path::new(dir).join(e.path().strip_prefix(&base).unwrap()),
                                e.file_type().is_dir(),
                            )
                            .is_ignore())
            });
        for item in walk {
            let entry = item?;
            let meta = entry.metadata()?;
            if meta.is_symlink() {
                continue;
            }
            let child = entry.path().strip_prefix(&base)?;
            let rel = if child.as_os_str().is_empty() {
                dir.to_owned()
            } else {
                slash(&Path::new(dir).join(child))?
            };
            result.insert(rel, Stamp(meta.is_dir(), meta.len(), meta.modified()?));
        }
        Ok(result)
    }

    fn digest(&mut self, db: &Connection, dir: &str) -> Result<String> {
        if let Some(digest) = self.digests.get(dir) {
            return Ok(digest.clone());
        }
        let entries = self.inventory(dir)?;
        let mut h = Xxh3::new();
        for (path, stamp) in entries {
            let ty = existing(db, &path)?
                .map(|(_, ty, _)| ty)
                .filter(|ty| matches!(ty, 2 | 7) == stamp.0)
                .unwrap_or(if stamp.0 { 2 } else { 0 });
            field(
                &mut h,
                Path::new(&path)
                    .strip_prefix(dir)?
                    .as_os_str()
                    .as_encoded_bytes(),
            );
            field(&mut h, &ty.to_le_bytes());
        }
        let digest = format!("{:016x}", h.digest());
        self.digests.insert(dir.to_owned(), digest.clone());
        self.refreshed += 1;
        Ok(digest)
    }

    pub fn reason(&mut self, db: &Connection, c: &Command) -> Result<Option<String>> {
        let (state, reason, fp) =
            db.fetch_install_command_status(c.id, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        if state != "clean" {
            return Ok(Some(if state == "running" {
                "interrupted attempt".into()
            } else {
                reason
            }));
        }
        if fp.as_ref() != Some(&c.fingerprint) {
            return Ok(Some("command, environment or shell changed".into()));
        }
        for (path, old) in collect_rows(
            |f| db.for_each_install_input_signature(c.id, f),
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            check_input_order(db, c, &path)?;
            if input_signature(self.root, &path)? != old {
                return Ok(Some(format!("input changed: {path}")));
            }
        }
        for (path, _, old, _) in outputs(db, c.id)? {
            if signature(self.root, &path)? != old {
                return Ok(Some(format!("output changed: {path}")));
            }
        }
        for (dir, old) in collect_rows(
            |f| db.for_each_install_watch_digest(c.id, f),
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            if self.digest(db, &dir)? != old {
                return Ok(Some(format!("membership changed: {dir}")));
            }
        }
        Ok(None)
    }

    pub fn execute(
        &mut self,
        db: &Connection,
        c: &Command,
        forced: bool,
        run: impl FnOnce(
            &ignore::gitignore::Gitignore,
        ) -> Result<(std::process::ExitStatus, Observations)>,
    ) -> Result<Outcome> {
        let why = if forced {
            "named predecessor ran".to_owned()
        } else if let Some(why) = self.reason(db, c)? {
            why
        } else {
            crate::build_log::stdout(format_args!("Skip {}: clean", c.label));
            db.delete_install_change(c.id)?;
            return Ok(Outcome::Clean);
        };
        crate::build_log::stdout(format_args!("Run {}: {why}", c.label));
        for (path, kind, _, _) in outputs(db, c.id)? {
            let dest = safe(self.root, &path)?;
            if kind == "file" {
                if let Some((_, _, Some(owner))) = existing(db, &path)? {
                    if owner != c.id {
                        bail!(
                            "{} cannot overwrite {path} owned by producer {owner}",
                            c.label
                        );
                    }
                }
                fs::create_dir_all(dest.parent().unwrap())?;
            }
        }
        safe(self.root, &c.dir)?;
        let mut prepared = c
            .copy
            .as_ref()
            .map(|copy| copy.prepare(self, db, c.id))
            .transpose()?;
        let before = if let Some(copy) = &mut prepared {
            std::mem::take(&mut copy.before)
        } else {
            self.inventory("")?
        };
        let declared = prepared
            .as_ref()
            .map(|copy| copy.destinations())
            .unwrap_or_default();
        let mut partial = HashSet::new();
        for (path, old) in collect_rows(
            |f| db.for_each_install_partial_signature(c.id, f),
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            if signature(self.root, &path)? == old {
                partial.insert(path);
            }
        }
        let tx = db.unchecked_transaction()?;
        tx.interrupt_install_attempts(c.id)?;
        let attempt = tx.insert_install_attempt(c.id, &why)?;
        tx.start_install_command(c.id, &why, &c.fingerprint)?;
        tx.commit()?;
        self.run += 1;
        self.refresh();
        let mut ignored = false;
        let result = (|| -> Result<_> {
            let adopted;
            let (status, seen) = if let Some(copy) = prepared {
                for path in copy.observations.reads.keys() {
                    check_input_order(db, c, path)?;
                }
                let files = Observations {
                    writes: declared.iter().cloned().collect(),
                    ..Observations::default()
                };
                self.validate_writes(db, c, &files, &before, &partial, &declared)?;
                let start = Instant::now();
                let result = copy.apply(self.root, &before);
                tupdb::db::record_rule_timing(db, c.id, start.elapsed())?;
                result?;
                adopted = copy.adopted;
                (std::process::ExitStatus::default(), copy.observations)
            } else {
                adopted = HashSet::new();
                run(&self.ignore)?
            };
            let pending = seen
                .writes
                .union(&seen.deletes)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n");
            let tx = db.unchecked_transaction()?;
            tx.set_install_attempt_pending(attempt, &pending)?;
            // Keep retry evidence even if the shell exits unsuccessfully or
            // publication fails. It grants no ownership or cleanup rights.
            for path in &seen.writes {
                if (partial.contains(path)
                    || (!before.contains_key(path) && existing(&tx, path)?.is_none()))
                    && safe(self.root, path)?.is_file()
                {
                    tx.upsert_install_partial(c.id, path, &signature(self.root, path)?)?;
                }
            }
            tx.commit()?;
            let transfers = self.validate_writes(db, c, &seen, &before, &partial, &declared)?;
            if !status.success() {
                for (path, _, old, _) in outputs(db, c.id)? {
                    if !seen.writes.contains(&path) && signature(self.root, &path)? != old {
                        bail!("Shell exited with {status} and did not repair stale output {path}");
                    }
                }
                ignored = c.ignore && status.code().is_some();
                bail!("Shell exited with {status}. For missing producers run 'tuporc install' without targets or include their directory");
            }
            self.publish(db, c, attempt, &before, seen, Claims { adopted, transfers })
        })();
        match result {
            Ok(outcome) => Ok(outcome),
            Err(e) => {
                let message = format!(
                    "{} attempt {attempt}: {e:#}. Partial filesystem changes may remain",
                    c.label
                );
                let tx = db.unchecked_transaction()?;
                tx.fail_install_command(c.id, &message)?;
                tx.fail_install_attempt(attempt, &message)?;
                tx.commit()?;
                if ignored {
                    crate::build_log::stderr(format_args!("Warning: {message}"));
                    Ok(Outcome::Incomplete)
                } else {
                    bail!("{message}")
                }
            }
        }
    }

    fn validate_writes(
        &self,
        db: &Connection,
        c: &Command,
        seen: &Observations,
        before: &Snapshot,
        partial: &HashSet<String>,
        declared: &HashSet<String>,
    ) -> Result<HashMap<String, (i64, i64)>> {
        let mut transfers = HashMap::new();
        for path in seen.writes.union(&seen.deletes) {
            let current = safe(self.root, path)?;
            if let Some((_, 4, Some(id))) = existing(db, path)? {
                if id != c.id && !db.is_install_command(id, |r| r.get(0))? {
                    bail!("Ownership conflict at {path}: already generated by rule {id}");
                }
            }
            let owner = db
                .fetch_install_output_owner(path, |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                })
                .optional()?;
            if let Some((id, state, name, source, line, script, node)) = owner {
                if id != c.id {
                    // An explicit glob exclusion hands off a file only to a declared copy.
                    if state != "retired"
                        && !(declared.contains(path)
                            && copy::Copy::parse(&script)?
                                .is_some_and(|copy| copy.excludes_output(Path::new(path))))
                    {
                        bail!("Ownership conflict at {path}: {name} #{id} ({source}:{line}) already owns it");
                    }
                    transfers.insert(path.clone(), (id, node));
                }
                continue;
            }
            if let Some((_, 4, Some(id))) = existing(db, path)? {
                bail!("Ownership conflict at {path}: already generated by {id}");
            }
            if current.is_dir() && before.get(path).is_none_or(|stamp| stamp.0) {
                continue;
            }
            if declared.contains(path) && existing(db, path)?.is_none_or(|(_, ty, _)| ty == 0) {
                continue;
            }
            if !partial.contains(path)
                && (before.contains_key(path) || existing(db, path)?.is_some())
            {
                bail!("Refusing ownership of pre-existing source or unproven destination {path}. Use a declared mapping or a clean staging root");
            }
        }
        Ok(transfers)
    }

    fn publish(
        &mut self,
        db: &Connection,
        c: &Command,
        attempt: i64,
        before: &Snapshot,
        seen: Observations,
        claims: Claims,
    ) -> Result<Outcome> {
        let previous = outputs(db, c.id)?;
        let mut retained = false;
        let mut products = BTreeMap::new();
        for path in &seen.writes {
            let dest = safe(self.root, path)?;
            if dest.is_file() || (dest.is_dir() && !before.contains_key(path)) {
                products.insert(path.clone(), signature(self.root, path)?);
            }
        }
        let mut released = Vec::new();
        for (path, kind, old, node) in &previous {
            if let Some(value) = products.get(path) {
                if (kind == "directory") != (value == "directory") {
                    bail!("Output changed type: {path}");
                }
                continue;
            }
            let now = signature(self.root, path)?;
            if now == "missing" && seen.deletes.contains(path) {
                released.push((path, *node, kind));
                continue;
            }
            if &now != old {
                bail!("Shell did not repair stale output {path}");
            }
            retained = true;
            crate::build_log::stdout(format_args!(
                "Preserve {}: unchanged output {path} was not rewritten",
                c.label
            ));
        }
        let mut inputs = Vec::new();
        for (path, kind) in &seen.reads {
            if products.contains_key(path) || previous.iter().any(|(p, _, _, _)| p == path) {
                continue;
            }
            if c.copy.is_none() {
                check_input_order(db, c, path)?;
            }
            let absolute = input_path(self.root, path)?;
            if !absolute.is_file() {
                if before.get(path).is_some_and(|s| !s.0) && !seen.deletes.contains(path) {
                    bail!("Input disappeared during installation: {path}");
                }
                continue;
            }
            let m = absolute.metadata()?;
            let stamp = Stamp(false, m.len(), m.modified()?);
            if before.get(path) != Some(&stamp) {
                bail!("Input changed during installation: {path}");
            }
            inputs.push((path, *kind, input_signature(self.root, path)?));
        }
        let mut roots: Vec<String> = Vec::new();
        for dir in &seen.listings {
            if roots.iter().any(|p| Path::new(dir).starts_with(p)) {
                continue;
            }
            let under = |path: &str| Path::new(path).starts_with(dir);
            let writes =
                products.keys().any(|p| under(p)) || previous.iter().any(|(p, _, _, _)| under(p));
            let reads = inputs.iter().any(|(p, _, _)| under(p));
            if writes && reads {
                bail!("Ambiguous source and destination overlap at {dir}. Use an explicit install rule");
            }
            if writes || !before.contains_key(dir) {
                continue;
            }
            let current = self.inventory(dir)?;
            let old = before
                .iter()
                .filter(|(path, _)| under(path))
                .map(|(p, s)| (p, s.0));
            if !old.eq(current.iter().map(|(p, s)| (p, s.0))) {
                bail!("Directory membership changed during installation: {dir}");
            }
            roots.push(dir.clone());
        }
        let uncertain = seen.uncertain
            || (products.is_empty()
                && !retained
                && released.is_empty()
                && roots.is_empty()
                && (!inputs.is_empty() || !seen.writes.is_empty() || !seen.deletes.is_empty()));
        if uncertain {
            let message = format!(
                "{}: uncertain file activity without complete evidence, retry on next installation",
                c.label
            );
            let tx = db.unchecked_transaction()?;
            tx.mark_install_attempt_uncertain(attempt, &message)?;
            tx.mark_install_command_uncertain(c.id, &message)?;
            tx.commit()?;
            crate::build_log::stderr(format_args!("Warning: {message}"));
            return Ok(Outcome::Incomplete);
        }
        let tx = db.unchecked_transaction()?;
        if !retained {
            tx.delete_install_input_edges(c.id)?;
            tx.delete_install_inputs(c.id)?;
        } else {
            // Retain dependencies of skipped copies. A removed source in a
            // shrinking tree must not trigger another run until it reappears.
            for path in collect_rows(
                |f| tx.for_each_install_input_path(c.id, f),
                |r| r.get::<_, String>(0),
            )? {
                if !before.contains_key(&path) && !input_path(self.root, &path)?.try_exists()? {
                    tx.mark_install_input_missing(c.id, &path, attempt)?;
                }
            }
        }
        for path in collect_rows(
            |f| tx.for_each_install_watch_path(c.id, f),
            |r| r.get::<_, String>(0),
        )? {
            if (retained || !before.contains_key(&path)) && !roots.contains(&path) {
                roots.push(path);
            }
        }
        tx.delete_install_watches(c.id)?;
        for (path, kind, hash) in inputs {
            let id = materialize(&tx, self.root, path, None)?;
            edge(&tx, id, c.id, 10)?;
            tx.upsert_install_input(c.id, id, path, kind.into(), &hash, attempt)?;
        }
        for dir in roots {
            let digest = self.digest(&tx, &dir)?;
            tx.insert_install_root(&dir)?;
            tx.upsert_install_watch(c.id, &dir, &digest, attempt)?;
        }
        for (path, node, kind) in released {
            tx.delete_install_output(c.id, path)?;
            if kind == "file" {
                release(&tx, c.id, node, false)?;
            }
        }
        for (path, hash) in &products {
            let kind = if hash == "directory" {
                "directory"
            } else {
                "file"
            };
            if kind == "file" {
                if let Some(&(owner, node)) = claims.transfers.get(path) {
                    tx.delete_install_output_edge(owner, node)?;
                    tx.delete_install_output(owner, path)?;
                }
            }
            let node = materialize(&tx, self.root, path, Some((c.id, hash)))?;
            if kind == "file" {
                edge(&tx, c.id, node, 4)?;
                if !previous
                    .iter()
                    .any(|(p, _, old, _)| p == path && old == hash)
                {
                    tx.mark_install_consumers_changed(node)?;
                }
            }
            tx.upsert_install_output(
                c.id,
                node,
                path,
                kind,
                hash,
                (!claims.adopted.contains(path)).into(),
                attempt,
            )?;
        }
        tx.complete_install_command(c.id, attempt)?;
        tx.complete_install_attempt(attempt)?;
        tx.delete_install_change(c.id)?;
        tx.delete_install_partials(c.id)?;
        tx.commit()?;
        self.claimed += products.values().filter(|v| *v != "directory").count();
        self.refresh();
        Ok(Outcome::Published)
    }

    pub fn cleanup(&mut self, db: &Connection, targets: &[String]) -> Result<()> {
        let retired = collect_rows(
            |f| db.for_each_retired_install_command(f),
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )?;
        for (id, dir, name) in retired {
            if !targets.is_empty()
                && !targets
                    .iter()
                    .any(|t| t == "." || Path::new(&dir).starts_with(t.trim_start_matches("./")))
            {
                continue;
            }
            let tx = db.unchecked_transaction()?;
            for (path, kind, hash, node) in outputs(&tx, id)? {
                if kind != "file" {
                    continue;
                }
                let eligible = tx.can_remove_retired_install_output(id, node, |r| r.get(0))?;
                let status = signature(self.root, &path);
                if let Err(err) = &status {
                    if err.downcast_ref::<std::io::Error>().is_some() {
                        bail!("Cannot verify retired output {path}, cleanup pending: {err}");
                    }
                }
                if eligible && status.as_ref().is_ok_and(|s| s == &hash) {
                    let dest = safe(self.root, &path)?;
                    if !dest
                        .parent()
                        .unwrap()
                        .canonicalize()?
                        .starts_with(self.root.canonicalize()?)
                    {
                        bail!("Unsafe retirement path {path}");
                    }
                    fs::remove_file(&dest)
                        .wrap_err_with(|| format!("Retiring {name} #{id}: {path}"))?;
                    self.removed += 1;
                    crate::build_log::stdout(format_args!("Retired {name} #{id}: removed {path}"));
                    release(&tx, id, node, false)?;
                } else if status.as_deref().ok() == Some("missing") {
                    release(&tx, id, node, false)?;
                } else {
                    self.preserved += 1;
                    crate::build_log::stderr(format_args!(
                        "Retired {name} #{id}: preserved changed, linked or reassigned file {path}"
                    ));
                    release(&tx, id, node, true)?;
                }
            }
            tx.delete_install_outputs(id)?;
            tx.delete_install_inputs(id)?;
            tx.delete_install_watches(id)?;
            tx.delete_install_partials(id)?;
            tx.delete_retired_install_command(id)?;
            tx.delete_install_graph_node(id)?;
            tx.commit()?;
        }
        db.cleanup_unused_install_records()?;
        Ok(())
    }
}

fn release(db: &Connection, command: i64, node: i64, preserve: bool) -> Result<()> {
    db.delete_install_output_edge(command, node)?;
    if preserve {
        db.preserve_install_path_node(node, command)?;
    } else {
        db.delete_install_path_node(node, command)?;
    }
    Ok(())
}
