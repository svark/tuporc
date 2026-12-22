use super::manifest::{input_path, linked, safe, Checks, Snapshot, Stamp};
use super::*;
use globset::{GlobBuilder, GlobMatcher};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};

const PREFIX: &str = "tup-install-copy ";

pub(super) struct Copy {
    source: PathBuf,
    target: PathBuf,
    pattern: Option<GlobMatcher>,
    tree: bool,
    excluded: Vec<String>,
}

fn logical(value: &str) -> Result<PathBuf> {
    let path = PathBuf::from(value);
    if value.is_empty()
        || value.contains(['\\', ':'])
        || path.components().any(|part| {
            !matches!(part, std::path::Component::Normal(name)
            if !name.eq_ignore_ascii_case(".git") && !name.eq_ignore_ascii_case(".tup"))
        })
    {
        bail!("Invalid install-copy workspace path {value:?}");
    }
    Ok(path)
}

fn path_key(path: &Path) -> PathBuf {
    if cfg!(windows) {
        PathBuf::from(path.as_os_str().to_string_lossy().to_lowercase())
    } else {
        path.to_owned()
    }
}

impl Copy {
    pub(super) fn parse(text: &str) -> Result<Option<Self>> {
        let Some(fields) = text.strip_prefix(PREFIX) else {
            return Ok(None);
        };
        let fields: Vec<String> =
            serde_json::from_str(fields).wrap_err("Invalid install-copy mapping")?;
        let [kind, source, target, excluded @ ..] = fields.as_slice() else {
            bail!("install-copy needs a kind, source and destination");
        };
        let source = logical(source)?;
        let target = logical(target)?;
        let pattern = match kind.as_str() {
            "file" | "tree" if excluded.is_empty() => None,
            "glob" => Some(
                GlobBuilder::new(source.file_name().and_then(|v| v.to_str()).unwrap())
                    .literal_separator(true)
                    .case_insensitive(cfg!(windows))
                    .build()?
                    .compile_matcher(),
            ),
            _ => bail!("Invalid install-copy kind or exclusions"),
        };
        for name in excluded {
            if logical(name)?.components().count() != 1 {
                bail!("Invalid install-copy glob exclusion {name}");
            }
        }
        if pattern.is_some()
            && (source.parent() == Some(Path::new("")) || target.parent() == Some(Path::new("")))
        {
            bail!("install-copy glob needs source and destination directories");
        }
        Ok(Some(Self {
            source,
            target,
            pattern,
            tree: kind == "tree",
            excluded: excluded.to_vec(),
        }))
    }

    fn excludes_name(&self, key: &Path) -> bool {
        self.excluded
            .iter()
            .any(|name| path_key(Path::new(name)).file_name() == key.file_name())
    }

    pub(super) fn excludes_output(&self, path: &Path) -> bool {
        let key = path_key(path);
        key.parent() == path_key(&self.target).parent() && self.excludes_name(&key)
    }

    fn matches_base(&self, path: &Path, spec: &Path) -> bool {
        let key = path_key(path);
        let spec_key = path_key(spec);
        if let Some(pattern) = &self.pattern {
            let visible = path
                .file_name()
                .is_some_and(|name| !name.to_string_lossy().starts_with('.'))
                || self
                    .source
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'));
            return visible
                && key.parent() == spec_key.parent()
                && path
                    .file_name()
                    .is_some_and(|name| pattern.is_match(Path::new(name)))
                && !self.excludes_name(&key);
        }
        if self.tree {
            return key.starts_with(spec_key);
        }
        key == spec_key
    }

    pub(super) fn consumes(&self, path: &Path) -> bool {
        self.matches_base(path, &self.source)
    }

    pub(super) fn produces(&self, path: &Path) -> bool {
        self.matches_base(path, &self.target)
    }

    pub(super) fn input_root(&self) -> &Path {
        self.watch().unwrap_or(&self.source)
    }

    fn watch(&self) -> Option<&Path> {
        if self.pattern.is_some() {
            self.source.parent()
        } else {
            self.tree.then_some(&self.source)
        }
    }

    pub(super) fn prepare(&self, checks: &Checks, db: &Connection, id: i64) -> Result<Prepared> {
        let root = checks.root;
        let source = self.watch().unwrap_or(&self.source);
        let target = if self.pattern.is_some() {
            self.target.parent().unwrap()
        } else {
            &self.target
        };
        let real_source = input_path(root, &slash(source)?)?;
        safe(root, &slash(target)?)?;
        let canonical_root = root.canonicalize()?;
        let destination = path_key(&canonical_root.join(target));
        let canonical_source = path_key(
            &real_source
                .canonicalize()
                .wrap_err_with(|| format!("Missing install-copy source {}", source.display()))?,
        );
        if canonical_source.starts_with(&destination) || destination.starts_with(&canonical_source)
        {
            bail!(
                "Overlapping install-copy paths {} and {}",
                source.display(),
                target.display()
            );
        }

        let mut before = if let Some(dir) = self.watch() {
            checks.inventory(&slash(dir)?)?
        } else {
            [(slash(source)?, Stamp::from_path(&real_source)?)].into()
        };
        if before
            .get(&slash(source)?)
            .is_none_or(|s| s.0 != self.watch().is_some())
        {
            bail!(
                "Unexpected install-copy source type at {}",
                source.display()
            );
        }
        let mut observations = trace::Observations::default();
        let mut jobs = Vec::new();
        let mut dirs = Vec::new();
        let mut adopted = HashSet::new();
        let mut candidates = BTreeSet::new();
        for (name, stamp) in &before {
            let path = Path::new(name);
            if self.tree && stamp.0 {
                if path == source {
                    dirs.push(slash(target)?);
                } else {
                    dirs.push(slash(&target.join(path.strip_prefix(source)?))?);
                }
                continue;
            }
            if stamp.0 || !self.consumes(path) {
                continue;
            }
            let out = if self.tree {
                target.join(path.strip_prefix(source)?)
            } else if self.pattern.is_some() {
                target.join(path.file_name().unwrap())
            } else {
                target.to_owned()
            };
            let dest = slash(&out)?;
            observations
                .reads
                .insert(name.clone(), tupetw::EventType::Read as u8);
            candidates.insert(dest.clone());
            jobs.push((name.clone(), dest));
        }

        let prior: HashSet<_> = super::manifest::outputs(db, id)?
            .into_iter()
            .map(|(p, _, _, _)| p)
            .collect();
        for dest in candidates {
            let path = safe(root, &dest)?;
            match path.metadata() {
                Ok(meta) if meta.is_file() => {
                    before.insert(dest.clone(), Stamp::from_metadata(&meta)?);
                    if !prior.contains(&dest) {
                        adopted.insert(dest.clone());
                    }
                }
                Ok(_) => bail!("Expected install-copy file at {dest}"),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => {
                    return Err(error)
                        .wrap_err_with(|| format!("Inspect install-copy destination {dest}"))
                }
            }
            observations.writes.insert(dest);
        }
        for dir in &dirs {
            let path = safe(root, dir)?;
            match path.metadata() {
                Ok(meta) if meta.is_dir() => {
                    before.insert(dir.clone(), Stamp::from_metadata(&meta)?);
                }
                Ok(_) => bail!("Expected install-copy directory at {dir}"),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    observations.writes.insert(dir.clone());
                }
                Err(error) => {
                    return Err(error)
                        .wrap_err_with(|| format!("Inspect install-copy directory {dir}"))
                }
            }
        }
        if let Some(dir) = self.watch() {
            observations.listings.insert(slash(dir)?);
        }
        Ok(Prepared {
            before,
            adopted,
            jobs,
            dirs,
            observations,
        })
    }
}

pub(super) struct Prepared {
    pub before: Snapshot,
    pub adopted: HashSet<String>,
    jobs: Vec<(String, String)>,
    dirs: Vec<String>,
    pub observations: trace::Observations,
}

impl Prepared {
    pub fn destinations(&self) -> HashSet<String> {
        self.jobs.iter().map(|(_, dest)| dest.clone()).collect()
    }

    pub fn apply(&self, root: &Path, before: &Snapshot) -> Result<()> {
        for dir in &self.dirs {
            fs::create_dir_all(safe(root, dir)?)
                .wrap_err_with(|| format!("Create install directory {dir}"))?;
        }
        for (src, dst) in &self.jobs {
            let source = input_path(root, src)?;
            let output = safe(root, dst)?;
            let existed = before.contains_key(dst);
            if existed && identical(&source, &output)? {
                continue;
            }
            let parent = output.parent().unwrap();
            fs::create_dir_all(parent)?;
            let pending = stage(&source, parent)?;
            if Stamp::from_path(&source)? != before[src] {
                bail!("Install source changed during copy: {src}");
            }
            if existed {
                let old = if self.adopted.contains(dst) {
                    Some(backup(root, dst, &output)?)
                } else {
                    None
                };
                if Stamp::from_path(&output)? != before[dst] {
                    bail!("Install destination changed during copy: {dst}");
                }
                if let Some(old) = old {
                    if !identical(&old, &output)? {
                        bail!("Install destination changed after backup: {dst}");
                    }
                }
                pending.persist(&output).map_err(|error| error.error)
            } else {
                pending
                    .persist_noclobber(&output)
                    .map_err(|error| error.error)
            }
            .wrap_err_with(|| format!("Publish install-copy destination {dst}"))?;
        }
        Ok(())
    }
}

fn stage(source: &Path, parent: &Path) -> Result<tempfile::NamedTempFile> {
    let mut source = File::open(source)?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    std::io::copy(&mut source, temp.as_file_mut())?;
    #[cfg(unix)]
    temp.as_file()
        .set_permissions(source.metadata()?.permissions())?;
    temp.as_file().sync_all()?;
    Ok(temp)
}

fn backup(root: &Path, path: &str, source: &Path) -> Result<PathBuf> {
    // Keep the original payload and its logical name under the workspace's
    // private database directory. An interrupted run can leave extra backups.
    let private = root.join(".tup");
    if linked(&private.symlink_metadata()?) {
        bail!("Cannot back up install outputs through a linked .tup");
    }
    let backup = safe(&private, &format!("install-adoption/{path}"))?;
    let parent = backup.parent().unwrap();
    fs::create_dir_all(parent)?;
    let mut temp = tempfile::Builder::new()
        .prefix(&format!(
            "{}-",
            backup.file_name().unwrap().to_string_lossy()
        ))
        .tempfile_in(parent)?;
    std::io::copy(&mut File::open(source)?, temp.as_file_mut())?;
    temp.as_file().sync_all()?;
    let (_, saved) = temp.keep().map_err(|error| error.error)?;
    crate::build_log::stdout(format_args!(
        "Backed up existing install destination {path} to {}",
        saved.display()
    ));
    Ok(saved)
}

fn identical(a: &Path, b: &Path) -> Result<bool> {
    let a = File::open(a)?;
    let b = File::open(b)?;
    if a.metadata()?.len() != b.metadata()?.len() {
        return Ok(false);
    }
    let (mut a, mut b) = (BufReader::new(a), BufReader::new(b));
    loop {
        let (a_bytes, b_bytes) = (a.fill_buf()?, b.fill_buf()?);
        let count = a_bytes.len().min(b_bytes.len());
        if a_bytes[..count] != b_bytes[..count] {
            return Ok(false);
        }
        if count == 0 {
            return Ok(a_bytes.len() == b_bytes.len());
        }
        a.consume(count);
        b.consume(count);
    }
}
