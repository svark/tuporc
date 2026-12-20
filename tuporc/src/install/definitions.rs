use super::*;
use tupdb::install_definitions::Tupinstall_definitionsSql;
use tupparser::transform::InstallTask;

fn graph_node(db: &Connection, parent: i64) -> Result<i64> {
    // A slash cannot occur in an ordinary basename. Don't put shell text or secrets in Node.
    Ok(db.insert_install_graph_node(parent)?)
}

fn reference(dir: &str, reference: &str) -> Result<(String, String)> {
    let Some((relative, name)) = reference.split_once("::") else {
        return Ok((dir.into(), reference.into()));
    };
    let mut path = PathBuf::from(dir);
    for part in Path::new(&relative.replace('\\', "/")).components() {
        match part {
            std::path::Component::Normal(p) => path.push(p),
            std::path::Component::CurDir => (),
            std::path::Component::ParentDir if path.pop() => (),
            _ => bail!("Install reference {reference} escapes the workspace"),
        }
    }
    Ok((slash(&path)?, name.into()))
}

// Match identical occurrences in order. Pair edits only inside unambiguous gaps.
fn matches(old: &[(i64, String)], new: &[String]) -> Vec<Option<usize>> {
    let mut pool = HashMap::<&str, std::collections::VecDeque<usize>>::new();
    for (idx, (_, fp)) in old.iter().enumerate() {
        pool.entry(fp).or_default().push_back(idx);
    }
    let mut result: Vec<_> = new
        .iter()
        .map(|fp| pool.get_mut(fp.as_str())?.pop_front())
        .collect();
    let mut left = (0, 0);
    let mut anchors: Vec<_> = result
        .iter()
        .enumerate()
        .filter_map(|(i, j)| j.map(|j| (i, j)))
        .collect();
    if anchors.windows(2).all(|p| p[0].1 < p[1].1) {
        anchors.push((new.len(), old.len()));
        for (right, end) in anchors {
            if right - left.0 == end - left.1 {
                for (slot, j) in result[left.0..right].iter_mut().zip(left.1..end) {
                    *slot = Some(j);
                }
            }
            left = (right + 1, end + 1);
        }
    }
    result
}

fn retire(db: &Connection, id: i64) -> Result<()> {
    db.retire_install_command(id)?;
    db.delete_install_command_inputs(id)?;
    db.delete_install_change(id)?;
    Ok(())
}

fn retire_tasks(db: &Connection) -> Result<()> {
    let mut ids = Vec::new();
    db.for_each_inactive_install_command(|r| {
        ids.push(r.get(0)?);
        Ok(())
    })?;
    for id in ids {
        retire(db, id)?;
    }
    Ok(())
}

pub(crate) fn reconcile(
    db: &Connection,
    srcid: i64,
    generation: i64,
    defs: &[InstallTask],
) -> Result<()> {
    if defs.is_empty() && !db.has_active_install_tasks(srcid, |r| r.get(0))? {
        return Ok(());
    }
    let (parent, filename) = db.fetch_install_owner(srcid, |r| Ok((r.get(0)?, r.get(1)?)))?;
    let dir = slash(&db.fetch_dirpath(parent)?)?;
    let owner = slash(&Path::new(&dir).join(filename))?;
    for def in defs {
        let task = match db
            .fetch_install_task_id(&owner, &def.name, |r| r.get(0))
            .optional()?
        {
            Some(id) => id,
            None => graph_node(db, parent)?,
        };
        db.upsert_install_task(
            task,
            srcid,
            &owner,
            &dir,
            &def.name,
            &def.source,
            def.line.into(),
            generation,
        )?;
        let refs = def
            .predecessors
            .iter()
            .map(|p| reference(&dir, p))
            .collect::<Result<BTreeSet<_>>>()?;
        let mut previous = BTreeSet::new();
        db.for_each_install_predecessor(task, |r| {
            previous.insert((r.get::<_, String>(0)?, r.get::<_, String>(1)?));
            Ok(())
        })?;
        if refs != previous {
            db.delete_install_predecessors(task)?;
            for (dir, name) in refs {
                db.insert_install_predecessor(task, &dir, &name)?;
            }
            invalidate(db, task, "predecessors changed")?;
        }
        let mut old = Vec::new();
        db.for_each_current_install_command(task, |r| {
            old.push((r.get(0)?, r.get(1)?));
            Ok(())
        })?;
        let fps: Vec<_> = def
            .commands
            .iter()
            .map(|c| fingerprint(&dir, &c.text, c.quiet, c.ignore_error, &def.env))
            .collect();
        let matched = matches(&old, &fps);
        let retained: Vec<_> = matched.iter().flatten().copied().collect();
        let mut sorted = retained.clone();
        sorted.sort_unstable();
        let reordered: HashSet<_> = retained
            .iter()
            .zip(&sorted)
            .filter_map(|(&a, &b)| (a != b).then_some(a))
            .collect();
        for (idx, (id, _)) in old.iter().enumerate() {
            if sorted.binary_search(&idx).is_err() {
                retire(db, *id)?;
            }
        }
        for (ord, c) in def.commands.iter().enumerate() {
            let id = match matched[ord] {
                Some(idx) => old[idx].0,
                None => graph_node(db, parent)?,
            };
            let reordered = matched[ord].is_some_and(|idx| reordered.contains(&idx));
            db.upsert_install_command(
                id,
                task,
                ord as i64,
                c.line.into(),
                &c.text,
                c.quiet.into(),
                c.ignore_error.into(),
                &fps[ord],
                reordered.into(),
            )?;
        }
    }
    db.deactivate_old_install_tasks(&owner, generation)?;
    retire_tasks(db)
}

pub(super) fn invalidate(db: &Connection, task: i64, why: &str) -> Result<()> {
    db.invalidate_install_commands(task, why)?;
    Ok(())
}

pub(crate) fn validate_definitions(db: &Connection) -> Result<()> {
    db.deactivate_deleted_install_tasks()?;
    retire_tasks(db)?;
    let mut dag = BuildGraph::default();
    let mut deps = Vec::new();
    db.for_each_active_install_dependency(|r| {
        deps.push((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<i64>>(3)?,
            r.get::<_, String>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, String>(6)?,
        ));
        Ok(())
    })?;
    let mut resolved = Vec::new();
    for (task, dir, name, old, owner, label, base) in deps {
        let mut ids = Vec::new();
        db.for_each_matching_install_task(&dir, &name, &base, &owner, |r| {
            ids.push(r.get::<_, i64>(0)?);
            Ok(())
        })?;
        let [pred] = ids.as_slice() else {
            bail!(
                "{owner} {label}: {} install predecessor {dir}::{name}",
                if ids.is_empty() {
                    "unknown"
                } else {
                    "ambiguous"
                }
            );
        };
        dag.add_edge(*pred, task);
        resolved.push((*pred, task, dir, name, old, owner, label));
    }
    if let Err(cycle) = dag.sort() {
        let (_, _, dir, name, _, owner, label) = resolved
            .iter()
            .find(|(pred, task, ..)| [*pred, *task] == cycle[..2])
            .expect("cycle contains a resolved predecessor");
        bail!("Cyclic install dependency: {owner} {label} requires {dir}::{name}");
    }
    for (pred, task, dir, name, old, ..) in resolved {
        if old != Some(pred) {
            db.bind_install_predecessor(task, &dir, &name, pred)?;
            invalidate(db, task, "predecessor binding changed")?;
        }
    }
    Ok(())
}

pub(crate) fn protect_manifests(db: &Connection) -> Result<()> {
    validate_definitions(db)?;
    // Transfer retired static install destinations through the ordinary File
    // state so the declared copy can check and adopt them after the build.
    let mut obsolete = Vec::new();
    db.for_each_obsolete_install_destination(|r| {
        obsolete.push((r.get::<_, i64>(0)?, r.get::<_, String>(1)?));
        Ok(())
    })?;
    if !obsolete.is_empty() {
        let mut scripts = Vec::new();
        db.for_each_install_copy_script(|r| {
            scripts.push(r.get::<_, String>(0)?);
            Ok(())
        })?;
        let mut declared = Vec::new();
        for script in scripts {
            declared.extend(copy::Copy::parse(&script)?);
        }
        for (id, path) in obsolete {
            let path = Path::new(&path);
            if declared
                .iter()
                .any(|copy| copy.produces(path.strip_prefix(".").unwrap_or(path)))
            {
                db.release_install_destination(id)?;
                db.clear_install_destination_deletion(id)?;
            }
        }
    }
    // A declared replacement can supersede a retired producer. Its own
    // verification must still succeed before cleanup releases the old record.
    db.delete_superseded_install_links()?;
    // Only successful installation can authorize cleanup. Missing files stay
    // in the producer index and are checked against the last manifest.
    db.protect_install_managed_deletions()?;
    Ok(())
}
