use super::*;
use tupparser::transform::InstallTask;

fn graph_node(db: &Connection, parent: i64) -> Result<i64> {
    // A slash cannot occur in an ordinary basename. Don't put shell text or secrets in Node.
    db.execute(
        "INSERT INTO Node(dir,type,name,flags,display_str)
        VALUES(?1,10,'&install/'||hex(randomblob(16)),'i','')",
        [parent],
    )?;
    Ok(db.last_insert_rowid())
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
    db.execute(
        "UPDATE InstallCommand SET state='retired', reason='definition removed' WHERE id=?1",
        [id],
    )?;
    db.execute(
        "DELETE FROM NormalLink WHERE to_id=?1 AND srcid IS NULL",
        [id],
    )?;
    db.execute("DELETE FROM ChangeList WHERE id=?1", [id])?;
    Ok(())
}

fn retire_tasks(db: &Connection) -> Result<()> {
    for id in rows(
        db,
        "SELECT c.id FROM InstallCommand c JOIN InstallTask t ON t.id=c.task
        WHERE t.active=0 AND c.state!='retired'",
        [],
        |r| r.get(0),
    )? {
        retire(db, id)?;
    }
    Ok(())
}

pub(crate) fn reconcile(
    db: &Connection,
    owner_id: i64,
    generation: i64,
    defs: &[InstallTask],
) -> Result<()> {
    if defs.is_empty()
        && !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM InstallTask WHERE owner_id=?1 AND active)",
            [owner_id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(());
    }
    let (parent, filename): (i64, String) =
        db.query_row("SELECT dir,name FROM Node WHERE id=?1", [owner_id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let dir = slash(&db.fetch_dirpath(parent)?)?;
    let owner = slash(&Path::new(&dir).join(filename))?;
    for def in defs {
        let task = match db
            .query_row(
                "SELECT id FROM InstallTask WHERE owner=?1 AND name=?2",
                params![owner, def.name],
                |r| r.get(0),
            )
            .optional()?
        {
            Some(id) => id,
            None => graph_node(db, parent)?,
        };
        db.execute(
            "INSERT INTO InstallTask VALUES(?1,?2,?3,?4,?5,?6,?7,?8,1)
            ON CONFLICT(id) DO UPDATE SET owner_id=excluded.owner_id, source=excluded.source,
            line=excluded.line,generation=excluded.generation,active=1",
            params![task, owner_id, owner, dir, def.name, def.source, def.line, generation],
        )?;
        db.execute("DELETE FROM InstallEnv WHERE task=?1", [task])?;
        for key in def.env.keys() {
            db.execute("INSERT INTO InstallEnv VALUES(?1,?2)", params![task, key])?;
        }
        let refs = def
            .predecessors
            .iter()
            .map(|p| reference(&dir, p))
            .collect::<Result<BTreeSet<_>>>()?;
        let previous = rows(
            db,
            "SELECT dir,name FROM InstallPredecessor WHERE task=?1",
            [task],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )?
        .into_iter()
        .collect::<BTreeSet<_>>();
        if refs != previous {
            db.execute("DELETE FROM InstallPredecessor WHERE task=?1", [task])?;
            for (dir, name) in refs {
                db.execute(
                    "INSERT INTO InstallPredecessor(task,dir,name) VALUES(?1,?2,?3)",
                    params![task, dir, name],
                )?;
            }
            invalidate(db, task, "predecessors changed")?;
        }
        let old=rows(db,"SELECT id,fingerprint FROM InstallCommand WHERE task=?1 AND state!='retired' ORDER BY ordinal",
            [task],|r| Ok((r.get(0)?,r.get(1)?)))?;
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
            db.execute("INSERT INTO InstallCommand(id,task,ordinal,line,script,quiet,ignore_error,fingerprint)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                ON CONFLICT(id) DO UPDATE SET ordinal=?3,line=?4,script=?5,quiet=?6,ignore_error=?7,
                fingerprint=?8,state=CASE WHEN ?9 OR fingerprint<>?8 THEN 'dirty' ELSE state END,
                reason=CASE WHEN ?9 THEN 'command order changed' WHEN fingerprint<>?8 THEN 'command changed' ELSE reason END",
                params![id,task,ord as i64,c.line,c.text,c.quiet,c.ignore_error,fps[ord],reordered])?;
        }
    }
    db.execute(
        "UPDATE InstallTask SET active=0 WHERE owner=?1 AND generation<>?2",
        params![owner, generation],
    )?;
    retire_tasks(db)
}

pub(super) fn invalidate(db: &Connection, task: i64, why: &str) -> Result<()> {
    db.execute(
        "UPDATE InstallCommand SET state='dirty',reason=?2 WHERE task=?1 AND state!='retired'",
        (task, why),
    )?;
    Ok(())
}

pub(crate) fn validate_definitions(db: &Connection) -> Result<()> {
    db.execute("UPDATE InstallTask SET active=0 WHERE owner_id IN (SELECT id FROM DeleteList WHERE type=5)",[])?;
    retire_tasks(db)?;
    let mut dag = incremental_topo::IncrementalTopo::new();
    let mut nodes = HashMap::new();
    let deps = rows(
        db,
        "SELECT p.task,p.dir,p.name,p.predecessor,t.owner,t.name,t.dir
        FROM InstallPredecessor p JOIN InstallTask t ON t.id=p.task WHERE t.active",
        [],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        },
    )?;
    for (task, dir, name, old, owner, label, base) in deps {
        let ids=rows(db,"SELECT id FROM InstallTask WHERE active AND dir=?1 AND name=?2 AND (?1<>?3 OR owner=?4)",
            params![dir,name,base,owner], |r|r.get::<_,i64>(0))?;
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
        let from = *nodes.entry(*pred).or_insert_with(|| dag.add_node());
        let to = *nodes.entry(task).or_insert_with(|| dag.add_node());
        dag.add_dependency(from, to).wrap_err_with(|| {
            format!("Cyclic install dependency: {owner} {label} requires {dir}::{name}")
        })?;
        if old != Some(*pred) {
            db.execute(
                "UPDATE InstallPredecessor SET predecessor=?4 WHERE task=?1 AND dir=?2 AND name=?3",
                params![task, dir, name, pred],
            )?;
            invalidate(db, task, "predecessor binding changed")?;
        }
    }
    Ok(())
}

pub(crate) fn protect_manifests(db: &Connection) -> Result<()> {
    validate_definitions(db)?;
    // A declared replacement can supersede a retired producer. Its own
    // verification must still succeed before cleanup releases the old record.
    db.execute(
        "DELETE FROM NormalLink AS old WHERE old.srcid IS NULL
        AND old.from_id IN (SELECT id FROM InstallCommand WHERE state='retired')
        AND EXISTS (SELECT 1 FROM Node n JOIN NormalLink replacement
            ON replacement.to_id=n.id AND replacement.from_id=n.srcid
            WHERE n.id=old.to_id AND replacement.srcid IS NOT NULL AND n.type=4
            AND replacement.from_id<>old.from_id)",
        [],
    )?;
    // Only successful installation can authorize cleanup. Missing files stay
    // in the producer index and are checked against the last manifest.
    db.execute("WITH RECURSIVE managed(id) AS (
        SELECT node FROM InstallOutput WHERE kind='file'
        UNION SELECT dir FROM Node JOIN managed ON Node.id=managed.id WHERE dir>0
    ) DELETE FROM ChangeList WHERE change=1 AND id IN (
        SELECT id FROM managed UNION SELECT id FROM InstallCommand UNION SELECT id FROM InstallTask)",[])?;
    Ok(())
}
