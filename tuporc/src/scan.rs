use crate::RowType::File;
use rayon::ThreadPoolBuilder;
use std::borrow::Borrow;
use std::cmp::PartialEq;
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::hash::{BuildHasher, Hash, Hasher};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::yield_now;
use std::time::{Duration, SystemTime};

use crate::cancellation;
use crate::eyre::WrapErr;
use crate::parse::compute_path_hash;
use crate::{is_tupfile, TermProgress};
use crossbeam::channel::{never, tick, Receiver, RecvTimeoutError, Sender};
use crossbeam::select;
use crossbeam::sync::WaitGroup;
use eyre::eyre;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use indicatif::ProgressBar;
use parking_lot::Mutex;
use tupdb::db::{Node, RowType, TupConnection, TupConnectionPool, TupConnectionRef};
use tupdb::deletes::LibSqlDeletes;
use tupdb::inserts::LibSqlInserts;
use tupdb::queries::LibSqlQueries;
use tupparser::transform::{compute_dir_hash, compute_hash};
use walkdir::{DirEntry, WalkDir};

const MAX_THRS_NODES: u8 = 4;
pub const MAX_THRS_DIRS: usize = 24;

enum FileType {
    DIR,
    FILE,
    LINK,
    OTHER,
}
impl FileType {
    fn from_fs(metadata: &fs::Metadata) -> FileType {
        if metadata.is_dir() {
            FileType::DIR
        } else if metadata.is_file() {
            FileType::FILE
        } else if metadata.is_symlink() {
            FileType::LINK
        } else {
            FileType::OTHER
        }
    }

    fn from_walkdir(metadata: &walkdir::Metadata) -> FileType {
        if metadata.is_dir() {
            FileType::DIR
        } else if metadata.is_file() {
            FileType::FILE
        } else if metadata.file_type().is_symlink() {
            FileType::LINK
        } else {
            FileType::OTHER
        }
    }
}
pub struct Metadata {
    file_type: FileType,
    modified: Option<SystemTime>,
}
impl From<&walkdir::Metadata> for Metadata {
    fn from(m: &walkdir::Metadata) -> Self {
        Metadata {
            file_type: FileType::from_walkdir(m),
            modified: m.modified().ok(),
        }
    }
}

impl From<&std::fs::Metadata> for Metadata {
    fn from(m: &std::fs::Metadata) -> Self {
        Metadata {
            file_type: FileType::from_fs(m),
            modified: m.modified().ok(),
        }
    }
}

impl Metadata {
    pub(crate) fn from_path(path: &Path) -> std::io::Result<Metadata> {
        let metadata = std::fs::metadata(path)?;
        Ok(Metadata {
            file_type: FileType::from_fs(&metadata),
            modified: metadata.modified().ok(),
        })
    }
    fn modified(&self) -> Option<SystemTime> {
        self.modified
    }
    pub(crate) fn is_dir(&self) -> bool {
        matches!(self.file_type, FileType::DIR)
    }
    pub(crate) fn is_file(&self) -> bool {
        matches!(self.file_type, FileType::FILE)
    }
    pub(crate) fn file_mtime(&self) -> i64 {
        self.modified()
            .and_then(|time| time.duration_since(SystemTime::UNIX_EPOCH).ok())
            .unwrap_or_default()
            .subsec_nanos() as i64
    }
}
pub static TUP_CONFIG: &str = "tup.config";
/// handle the tup scan command by walking the directory tree and adding dirs and files into node table.
pub(crate) fn scan_root(
    root: &Path,
    conn: TupConnectionPool,
    term_progress: &TermProgress,
) -> eyre::Result<()> {
    cancellation::check()?;
    // Detect a fresh database with no rules/tasks/globs so we can avoid marking every file modified.
    let is_fresh_db = {
        let c = conn.get().expect("unable to get connection from pool");
        c.has_no_rules_task_or_globs()?
    };
    insert_direntries(root, conn, term_progress, is_fresh_db)?;
    cancellation::check()
}

pub(crate) fn metadata(path: &Path) -> std::io::Result<Metadata> {
    Metadata::from_path(path)
}
/// `DirE` is our version of Walkdir's DirEntry. Keeping only the information we are interested in
#[derive(Clone, Debug)]
struct DirE {
    file_name: OsString,
    metadata: Option<walkdir::Metadata>,
    hashed_path: Option<HashedPath>, // this is an option to enable taking ownership of the path
}

impl DirE {
    fn try_from_entry(de: DirEntry) -> eyre::Result<Self> {
        let metadata = de
            .metadata()
            .wrap_err_with(|| format!("Cannot read metadata for {}", de.path().display()))?;
        Ok(DirE {
            file_name: de.file_name().to_owned(),
            metadata: Some(metadata),
            hashed_path: Some(HashedPath::from(de.into_path())),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn ends_with(&self, s: &str) -> bool {
        self.file_name.to_string_lossy().ends_with(s)
    }

    fn take_path(&mut self) -> HashedPath {
        self.hashed_path.take().unwrap()
    }

    fn get_hashed_path(&self) -> HashedPath {
        self.hashed_path.clone().unwrap()
    }

    fn is_dir(&self) -> bool {
        self.metadata.as_ref().map_or(false, |m| m.is_dir())
    }

    fn take_metadata(&mut self) -> Option<walkdir::Metadata> {
        self.metadata.take()
    }
}

#[derive(Debug, Clone)]
pub struct HashedPath {
    path: Arc<PathBuf>,
    hash: u64,
}

impl Hash for HashedPath {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl From<PathBuf> for HashedPath {
    fn from(p: PathBuf) -> Self {
        let rs = RandomState::new();
        let mut hasher = rs.build_hasher();
        p.hash(&mut hasher);
        HashedPath {
            path: Arc::new(p),
            hash: hasher.finish(),
        }
    }
}

impl AsRef<Path> for HashedPath {
    fn as_ref(&self) -> &Path {
        self.path.as_path()
    }
}

impl HashedPath {
    fn get_hash(&self) -> u64 {
        self.hash
    }
    fn get_path(&self) -> Arc<PathBuf> {
        self.path.clone()
    }
}

#[derive(Debug)]
struct DirChildren {
    parent_path: HashedPath,
    children: Vec<DirE>,
}

#[derive(Debug)]
struct DirSender {
    parent_path: HashedPath,
    sender: Sender<DirSender>,
}

impl Eq for DirChildren {}

impl Hash for DirChildren {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parent_path.hash(state)
    }
}

impl DirChildren {
    pub fn new(parent_path: HashedPath, children: Vec<DirE>) -> DirChildren {
        DirChildren {
            parent_path,
            children,
        }
    }

    fn get(self) -> (HashedPath, Vec<DirE>) {
        (self.parent_path, self.children)
    }
    fn parent_path(&self) -> &HashedPath {
        &self.parent_path
    }
}

impl DirSender {
    pub fn new(parent_path: HashedPath, sender: Sender<DirSender>) -> DirSender {
        DirSender {
            parent_path,
            sender,
        }
    }

    fn parent_path(&self) -> HashedPath {
        self.parent_path.clone()
    }
    fn sender(&self) -> &Sender<DirSender> {
        &self.sender
    }
}

#[derive(Clone, Debug)]
struct ProtoNode {
    p: DirE,
    // directory entry to be inserted into db
    dir_id: i64, // parent dir id
}

impl ProtoNode {
    pub fn new(p: DirE, pid: i64) -> ProtoNode {
        ProtoNode { p, dir_id: pid }
    }

    fn get_file_name(&self) -> &OsStr {
        &self.p.file_name
    }

    fn get_dir_id(&self) -> i64 {
        self.dir_id
    }

    fn take_path(&mut self) -> HashedPath {
        self.p.take_path()
    }
    pub(crate) fn take_metadata(&mut self) -> Option<walkdir::Metadata> {
        self.p.take_metadata()
    }
}

/// Node and it hashed path
#[derive(Clone, Debug)]
pub struct NodeAtPath {
    node: Node,
    pbuf: HashedPath,
}

impl NodeAtPath {
    /// create a new NodeAtPath
    pub fn new(node: Node, pbuf: HashedPath) -> NodeAtPath {
        NodeAtPath { node, pbuf }
    }

    pub fn get_prepared_node(&self) -> &Node {
        &self.node
    }
    pub fn get_hashed_path(&self) -> &HashedPath {
        &self.pbuf
    }
}

impl PartialEq<Self> for HashedPath {
    fn eq(&self, other: &Self) -> bool {
        self.get_hash() == other.get_hash()
            && self.get_path().as_path() == other.get_path().as_path()
    }
}

impl Eq for HashedPath {}

impl PartialEq<Self> for DirChildren {
    fn eq(&self, other: &Self) -> bool {
        self.parent_path() == other.parent_path()
    }
}

impl PartialEq<Self> for DirSender {
    fn eq(&self, other: &Self) -> bool {
        self.parent_path() == other.parent_path()
    }
}

impl Borrow<HashedPath> for DirChildren {
    fn borrow(&self) -> &HashedPath {
        self.parent_path()
    }
}

fn receive<T>(receiver: &Receiver<T>, stopped: &impl Fn() -> bool) -> Option<T> {
    while !stopped() {
        match receiver.recv_timeout(Duration::from_millis(100)) {
            Ok(value) => return Some(value),
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    None
}

fn walkdir_from(
    root: HashedPath,
    dir_sender: &Sender<DirSender>,
    dir_entry_sender: Sender<DirChildren>,
    ign: &Gitignore,
    follow_links: bool,
    stopped: &impl Fn() -> bool,
) -> Result<(), eyre::Error> {
    let mut children = Vec::new();
    for entry in WalkDir::new(root.as_ref())
        .follow_links(follow_links)
        .min_depth(1)
        .max_depth(1)
    {
        if stopped() {
            return Ok(());
        }
        // A partial listing must never reach the absent-node deletion pass.
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                if err.path().is_some_and(|p| ign.matched(p, true).is_ignore()) {
                    continue;
                }
                // A child may disappear between enumeration and stat.
                if err.depth() > 0
                    && err
                        .io_error()
                        .is_some_and(|e| e.kind() == ErrorKind::NotFound)
                {
                    continue;
                }
                return Err(err).wrap_err_with(|| {
                    format!(
                        "Cannot scan {}\n{}",
                        root.as_ref().display(),
                       "If build critical provide permissions to read, otherwise add to .tupignore",
                    )
                });
            }
        };
        let dir_entry = DirE::try_from_entry(entry)?;
        if dir_entry.is_dir() {
            let path = dir_entry.get_hashed_path();
            if ign.matched(path.get_path().as_path(), true).is_ignore() {
                log::debug!("ignoring path:{}", path.get_path().display());
                continue;
            }
            dir_sender.send(DirSender::new(path, dir_sender.clone()))?;
        }
        children.push(dir_entry);
    }

    dir_entry_sender.send(DirChildren::new(root.clone(), children))?;
    Ok(())
}

// prepare node for insertion into db
pub(crate) fn prepare_node_at_path<S: AsRef<str>>(
    dirid: i64,
    file_name: S,
    p: HashedPath,
    metadata: Option<Metadata>,
    rtype: &RowType,
    srcid: i64,
) -> NodeAtPath {
    let mtime = metadata.as_ref().map_or(0, Metadata::file_mtime);
    let node = Node::new_withsrc(
        0,
        dirid,
        mtime,
        file_name.as_ref().to_string(),
        *rtype,
        srcid,
    );
    NodeAtPath::new(node, p)
}
/// insert directory entries into Node table if not already added.
fn insert_direntries(
    root: &Path,
    pool: TupConnectionPool,
    term_progress: &TermProgress,
    is_fresh_db: bool,
) -> eyre::Result<()> {
    log::debug!("Inserting/updating directory entries to db");
    {
        let conn = pool.get().expect("unable to get connection from pool");
        tupdb::db::create_temptables(&conn)?;
        let mt = Some(metadata(root).wrap_err_with(|| format!("Cannot stat {}", root.display()))?);
        let root_node = prepare_node_at_path(
            0,
            ".",
            HashedPath::from(root.to_path_buf()),
            mt,
            &RowType::Dir,
            -1,
        );

        let compute_root_sha = || compute_dir_hash(root).ok();

        let inserted = conn.fetch_upsert_node_raw(&root_node.get_prepared_node(), || {
            compute_root_sha().unwrap_or_default()
        })?;

        let config = root.join(TUP_CONFIG);
        let mt = match metadata(&config) {
            Ok(mt) => Some(mt),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e).wrap_err_with(|| format!("Cannot stat {}", config.display())),
        };
        if mt.is_some() {
            let tup_config_node = prepare_node_at_path(
                inserted.get_id(),
                TUP_CONFIG,
                HashedPath::from(root.join(TUP_CONFIG)),
                mt,
                &File,
                -1,
            );
            let sha = compute_hash(&config)
                .wrap_err_with(|| format!("Cannot read {}", config.display()))?;
            conn.fetch_upsert_node_raw(&tup_config_node.get_prepared_node(), || sha.clone())?;
        }
    }

    let pb = term_progress.pb_main.clone();
    // Begin processing the directory tree
    let thread_pool_builder =
        ThreadPoolBuilder::new().thread_name(|i| format!("tup-scan-thread-{}", i));
    let thread_pool = thread_pool_builder.build()?;
    let aborted = AtomicBool::new(false);
    let stopped = || aborted.load(Ordering::Relaxed) || cancellation::requested();
    thread_pool.scope(|s| -> eyre::Result<()> {
        let error = Arc::new(Mutex::from(eyre::Ok(())));
        let wg = WaitGroup::new();
        {
            let (nodesender, nodereceiver) = crossbeam::channel::unbounded();
            let (dire_sender, dire_receiver) = crossbeam::channel::unbounded::<ProtoNode>();
            // Map of children of  directories as returned by walkdir. `DirChildren`
            let mut dir_children_set = HashSet::new();
            // map of database ids of directories
            let mut dir_id_by_path = HashMap::new();
            // channel for  tracking children of a directory `DirChildren`.
            let (dir_child_sender, dir_children_receiver) =
                crossbeam::channel::unbounded::<DirChildren>();
            // channel for tracking db ids of directories. This is an essential pre-step for inserting files into db.
            let (dirid_sender, dirid_receiver) = crossbeam::channel::unbounded::<(HashedPath, i64)>();
            let root_hp = HashedPath::from(root.to_path_buf());

            let root_hash_path = root_hp.clone();
            dir_id_by_path.insert(root_hp, 1);
            let ign = build_ignore(root)?;

            //println!("root:{:?}", root.to_path_buf());
            {
                let ign = ign.clone();
                s.spawn(move |_| {
                    let ticker = tick(Duration::from_millis(500));
                    let mut dirid_receiver = Some(dirid_receiver);
                    let mut dir_children_receiver = Some(dir_children_receiver);
                    let n1 = never();
                    let n2 = never();
                    let mut receiver_cnt = 2;

                    let send_children = move |dir_children: DirChildren, id| {
                        let (pp, children) = dir_children.get();
                        for p in children {
                            if let Err(crossbeam::channel::SendError(_)) = dire_sender.send(ProtoNode::new(p, id))
                            {
                                log::debug!(
                                    "unable to send directory entry under:{:?}",
                                    pp.get_path().as_path().display()
                                );
                                break;
                            }
                        }
                    };
                    while receiver_cnt != 0 {
                        select! {
                            recv(ticker) -> _ =>  {
                                if stopped() {
                                    log::debug!("recvd user interrupt");
                                    break;
                                }
                                continue;
                            }
                            recv(dirid_receiver.as_ref().unwrap_or(&n1)) -> dirid_res =>
                                match dirid_res {
                                    Ok((p, id)) => {
                                        if ign.matched(p.get_path().as_path(), true).is_ignore() {
                                           log::debug!("ignoring path:{}", p.get_path().as_path().display());
                                        }
                                        else if let Some(dir_children) = dir_children_set.take(&p) {
                                            send_children(dir_children, id)
                                        } else {
                                            dir_id_by_path.insert(p, id);
                                        }
                                    }
                                    _=> {
                                        dirid_receiver = None;
                                        receiver_cnt -= 1;
                                        log::debug!("dirid_receiver closed");
                                    }
                                },
                            recv(dir_children_receiver.as_ref().unwrap_or(&n2)) -> res =>
                                match res {
                                    Ok(dir_children) => {
                                       if let Some((_,id)) = dir_id_by_path.remove_entry(dir_children.parent_path()) {
                                           send_children(dir_children, id)
                                        }else {
                                            dir_children_set.insert(dir_children);
                                        }
                                    }
                                    _ => {
                                        dir_children_receiver = None;
                                        receiver_cnt -= 1;
                                        log::debug!("dir_children_receiver closed");
                                    }
                                }
                        }
                        yield_now();

                        if receiver_cnt == 1 && dir_children_set.len() == 0 && dir_id_by_path.len() == 0 {
                            // this is a way to break the chain of dependencies among receivers
                            break;
                        }
                    }
                });
            }
            {
                // threads below convert DirEntries to Nodes ready for sql queries/inserts
                for _ in 0..MAX_THRS_NODES {
                    let ns = nodesender.clone();
                    let dire_receiver = dire_receiver.clone();
                   // let dirid_sender = dirid_sender.clone();
                    //let pool = pool.clone();
                    s.spawn(move |_| {
                        while let Some(mut p) = receive(&dire_receiver, &stopped) {
                            let dirid = p.get_dir_id();
                            let hashed_path = p.take_path();
                            let mut metadata = p.take_metadata().as_ref().map(Metadata::from);
                            let file_name = p.get_file_name().to_string_lossy();
                            let rtype = if metadata.as_ref().map_or(false, |m| m.is_dir()) {
                                RowType::Dir
                            } else {
                                if is_tupfile(file_name.as_ref()) { RowType::TupF } else { File }
                            };
                            let node_at_path =
                                prepare_node_at_path(dirid, file_name, hashed_path, metadata.take().map(|m| m.into()), &rtype, -1);
                            if stopped() || ns.send(node_at_path).is_err() {
                                break;
                            }
                        }
                        drop(ns);
                        log::debug!("finished processing dire entries");
                    });
                }
                drop(nodesender);
            }
            {
                // Sink for the data being transferred over channels processed in different threads.
                // Thread below adds nodes to database for the nodes prepared so far.
                // Nodes are expected to have parent dir ids at this stage.
                // Once a dir is upserted this also sends database ids of dirs so that children of inserted dirs can also be inserted
                let pb = pb.clone();
                let wg = wg.clone();
                let pool = pool.clone();
                let dirid_sender = dirid_sender.clone();
                let term_progress = term_progress.clone();
                let err = error.clone();
                let aborted = &aborted;
                s.spawn(move |_| {
                    let mut conn = pool.get().expect("unable to get connection from pool");
                    let res = add_modify_nodes(
                        &mut conn,
                        nodereceiver,
                        dirid_sender,
                        &pb,
                        is_fresh_db,
                        &stopped,
                    )
                        .wrap_err("adding/modifying nodes");
                    log::debug!("finished adding nodes");
                    if let Err(error) = res {
                        term_progress.abandon(&pb, "Errors encountered while inserting scanned nodes");
                        let mut first_error = err.lock();
                        if first_error.is_ok() {
                            *first_error = Err(error);
                        }
                        aborted.store(true, Ordering::Relaxed);
                    } else if !stopped() {
                        term_progress.finish(&pb, "✔ Finished scanning");
                    }
                    drop(wg);
                });
            }
            let (dirs_sender, dirs_receiver) = crossbeam::channel::unbounded();
            let root_hash_path_hash = root_hash_path.get_hash();
            dirs_sender.send(DirSender::new(root_hash_path, dirs_sender.clone()))?;
            drop(dirs_sender);
            for i in 0..MAX_THRS_DIRS {
                // This loop spreads the task of walking over children among MAX_THRS_DIRS threads.
                // walkdir is only run for immediate children. When  we encounter dirs during a walkdir operation,
                // they are packaged in `dir_sender` queuing them until
                // they are popped for running walkdir on them with `dirs_receiver`.
                let dir_receiver = dirs_receiver.clone();
                let dir_child_sender = dir_child_sender.clone();
                let wg = wg.clone();
                let ign = ign.clone();
                let error = error.clone();
                let aborted = &aborted;
                s.spawn(move |_| {
                    // walkdir over the children and send the children for insertion into db using the sender for DirChildren.
                    // This is a sort of recursive, but instead of calling itself, it creates and sends a new DirSender for subdirectories within it.
                    // Eventually, each such  `DirSender` will be received by some sister thread which calls `walk_recvd_dirs` again on them
                    // to send the children of the subdirectory.

                    while let Some(dir_sender) = receive(&dir_receiver, &stopped) {
                        let follow_links = dir_sender.parent_path.get_hash().eq(&root_hash_path_hash);
                        if let Err(e) = walkdir_from(
                            dir_sender.parent_path(),
                            dir_sender.sender(),
                            dir_child_sender.clone(),
                            &ign,
                            follow_links,
                            &stopped,
                        ) {
                            if !stopped() {
                                let mut first_error = error.lock();
                                if first_error.is_ok() {
                                    *first_error = Err(e);
                                }
                                aborted.store(true, Ordering::Relaxed);
                            }
                            break;
                        }
                    }
                    drop(dir_receiver);
                    drop(dir_child_sender);
                    drop(wg);
                    log::debug!("Done with thread {}", i);
                });
            }
        }
        wg.wait();
        // Preserve the path and underlying OS error across the worker boundary.
        let result = std::mem::replace(&mut *error.lock(), Ok(()));
        result
    })?;
    cancellation::check()?;
    // PresentList is fully populated after scan; now mark missing filesystem nodes.
    {
        let conn = pool.get().expect("unable to get connection from pool");
        conn.mark_missing_not_deleted()?;
    }
    Ok(())
}

pub(crate) fn build_ignore(root: &Path) -> eyre::Result<Gitignore> {
    let mut binding = GitignoreBuilder::new(root);
    let builder = binding
        .add_line(None, ".tup")?
        .add_line(None, ".git")?
        .add_line(None, ".tupignore")?;
    let ignore_file = root.join(".tupignore");
    if ignore_file
        .try_exists()
        .wrap_err_with(|| format!("Cannot stat {}", ignore_file.display()))?
    {
        let err = builder.add(ignore_file);
        if let Some(err) = err {
            return Err(eyre!("unable to add .tupignore: {:?}", err));
        }
    }
    let ign = builder
        .build()
        .map_err(|e| eyre!("unable to build tupignore: {:?}", e))?;
    Ok(ign)
}
#[derive(Clone, Debug, PartialEq, Eq)]
enum NodeState {
    Absent,
    Modified,
    UnModified,
}

#[derive(Debug, Clone)]
struct NodeUpdateState {
    pub existing_node: Node,
    pub node_state: NodeState,
}

impl NodeUpdateState {
    pub fn new(existing_node: Node, node_state: NodeState) -> NodeUpdateState {
        NodeUpdateState {
            existing_node,
            node_state,
        }
    }
    pub(crate) fn is_modified_or_new(&self) -> bool {
        self.node_state == NodeState::Modified || self.node_state == NodeState::Absent
    }
    pub(crate) fn get_existing_node(&self) -> Node {
        self.existing_node.clone()
    }
}

fn fetch_node_update_state(conn: TupConnectionRef, node: &Node) -> NodeUpdateState {
    conn.fetch_node_by_dir_and_name_raw(node.get_dir(), node.get_name())
        .map_or(
            NodeUpdateState::new(Node::unknown(), NodeState::Absent),
            |existing_node| {
                let modified = needs_update(node, &existing_node);
                NodeUpdateState {
                    existing_node,
                    node_state: if modified {
                        NodeState::Modified
                    } else {
                        NodeState::UnModified
                    },
                }
            },
        )
}
fn needs_update(node: &Node, existing_node: &Node) -> bool {
    if existing_node.get_type().ne(&node.get_type()) {
        return true;
    }
    if (existing_node.get_mtime() - node.get_mtime()).abs() > 1 {
        return true;
    }
    if existing_node.get_display_str() != node.get_display_str() {
        return true;
    }
    if existing_node.get_flags() != node.get_flags() {
        return true;
    }
    if existing_node.get_srcid() != node.get_srcid() {
        return true;
    }
    false
}
/// For the received nodes which are already in database (with the same (name, dir)), this will
/// attempt to update their columns. Those not in database yet will be inserted.
fn add_modify_nodes(
    conn: &mut TupConnection,
    node_at_path_receiver: Receiver<NodeAtPath>,
    dirid_sender: Sender<(HashedPath, i64)>,
    progressbar: &ProgressBar,
    is_fresh_db: bool,
    stopped: &impl Fn() -> bool,
) -> eyre::Result<()> {
    let tx = conn.transaction()?;
    {
        let mut cnt = 0;
        let now = SystemTime::now();
        while let Some(node_at_path) = receive(&node_at_path_receiver, stopped) {
            let node = node_at_path.get_prepared_node();
            let pbuf = node_at_path.get_hashed_path();
            let node_state = fetch_node_update_state(tx.connection(), node);
            let existing_node = node_state.get_existing_node();
            let is_dir = node.get_type() == &RowType::Dir;
            let id = if node_state.is_modified_or_new() {
                // The database callback is infallible. Propagate denied reads
                // before committing its transaction, without eagerly hashing files.
                let mut denied = None;
                let compute_node_sha = || {
                    if is_dir {
                        return compute_path_hash(true, pbuf.clone());
                    }
                    compute_hash(pbuf.as_ref()).unwrap_or_else(|e| {
                        if e.kind() == ErrorKind::PermissionDenied {
                            denied = Some(e);
                        }
                        String::new()
                    })
                };
                let inserted =
                    tx.upsert_node_compact(&node, &existing_node, compute_node_sha, is_fresh_db)?;
                if let Some(e) = denied {
                    return Err(e)
                        .wrap_err_with(|| format!("Cannot read {}", pbuf.as_ref().display()));
                }
                inserted.get_id()
            } else {
                tx.mark_present(existing_node.get_id(), existing_node.get_type())?;
                existing_node.get_id()
            };
            if is_dir {
                if let Err(e) = dirid_sender.send((pbuf.clone(), id)) {
                    log::debug!("dirid_sender disconnected: {}", e);
                }
            }

            cnt += 1;
            progressbar.tick();
        }
        log::debug!(
            "added/modified {} nodes in {} secs",
            cnt,
            now.elapsed()?.as_secs()
        );
    }
    drop(node_at_path_receiver);
    drop(dirid_sender);
    if stopped() {
        return Ok(());
    }
    tx.prune_delete_of_present_list()
        .wrap_err("Building deleted list")?; // remove nodes marked as present from delete list (maybe from previous scans)
    tx.mark_absent_nodes_to_delete()
        .wrap_err("Marking absent nodes as deleted")?;
    // Enrich deletions for nodes whose parent directory entries are missing (orphans)
    tx.mark_missing_dirs_to_delete()
        .wrap_err("Marking empty generated dirs as deleted")?; // this ai says is needed for database integrity
    tx.mark_dir_dependents_to_delete()
        .wrap_err("Marking nodes of deleted dirs as deleted")?;
    tx.mark_orphan_dirgen_nodes()
        .wrap_err("Marking orphaned generated dirs")?;
    if !stopped() {
        tx.commit()?;
    }

    Ok(())
}

#[test]
fn failed_directory_walk_does_not_publish_an_empty_listing() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("vanished");
    let (dirs, _) = crossbeam::channel::unbounded();
    let (children, receiver) = crossbeam::channel::unbounded();
    let error = walkdir_from(
        HashedPath::from(path.clone()),
        &dirs,
        children,
        &build_ignore(tmp.path()).unwrap(),
        false,
        &|| false,
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("vanished"));
    assert!(receiver.try_recv().is_err());
}
