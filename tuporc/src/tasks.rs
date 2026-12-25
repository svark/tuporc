//! Explicit definetask targets are invocation-local. They have no tracked outputs.
use eyre::{bail, eyre, Result};
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;
use tupparser::transform::ExportedEnv;
use tupparser::ParsedTupfile;

#[derive(Default)]
pub(crate) struct TaskTargets {
    requested: Vec<(PathBuf, String)>,
    // The parser workers fill one slot per owning Tupfile, including its includes.
    owners: HashMap<PathBuf, Owner>,
}

#[derive(Default)]
struct Owner {
    names: Vec<String>,
    definitions: OnceLock<Definitions>,
}

#[derive(Default)]
struct Definitions {
    env: ExportedEnv,
    recipes: HashMap<String, Recipe>,
}

#[derive(Default)]
pub(crate) struct Recipe {
    pub dependencies: Vec<String>,
    pub inputs: Vec<String>,
    pub commands: Vec<String>,
}

pub(crate) struct Task<'a> {
    pub dir: &'a Path,
    pub name: &'a str,
    pub env: &'a ExportedEnv,
    pub recipe: &'a Recipe,
}

pub(crate) fn task_name(target: &Path) -> Option<&str> {
    target
        .file_name()?
        .to_str()?
        .strip_prefix("&task{")?
        .strip_suffix('}')
}

fn relative(path: &Path) -> &Path {
    path.strip_prefix(".").unwrap_or(path)
}

impl TaskTargets {
    pub fn new(targets: &[String]) -> Result<Self> {
        let mut tasks = Self::default();
        for target in targets {
            let path = Path::new(target);
            let Some(name) = task_name(path) else {
                continue;
            };
            if name.is_empty() || name.contains(['{', '}']) {
                bail!("Invalid task target: {target}");
            }
            let mut dir = PathBuf::new();
            for component in path.parent().unwrap().components() {
                match component {
                    Component::Normal(part) => dir.push(part),
                    Component::CurDir => (),
                    Component::ParentDir if dir.pop() => (),
                    _ => bail!("Task target outside the workspace: {target}"),
                }
            }
            tasks
                .owners
                .entry(dir.join("Tupfile"))
                .or_default()
                .names
                .push(name.to_owned());
            tasks.requested.push((dir, name.to_owned()));
        }
        Ok(tasks)
    }

    pub fn names(&self, owner: &Path) -> Option<&[String]> {
        self.owners
            .get(relative(owner))
            .map(|slot| slot.names.as_slice())
    }

    pub fn collect(&self, owner: &Path, parsed: &ParsedTupfile) -> Result<()> {
        let Some(slot) = self.owners.get(relative(owner)) else {
            return Ok(());
        };
        let mut defs = Definitions {
            env: parsed.exports.clone(),
            ..Default::default()
        };
        for (name, task) in parsed.task_recipes() {
            let recipe = defs.recipes.entry(name.clone()).or_default();
            recipe
                .dependencies
                .extend(task.task_prerequisites().map(str::to_owned));
            recipe.inputs.extend(task.file_prerequisites());
            recipe.commands.extend(task.get_recipe());
        }
        slot.definitions
            .set(defs)
            .map_err(|_| eyre!("Duplicate task owner {}", owner.display()))
    }

    pub fn ordered(&self) -> Result<Vec<Task<'_>>> {
        let mut ordered = Vec::new();
        let mut done = HashSet::new();
        for (dir, name) in &self.requested {
            let owner = dir.join("Tupfile");
            let defs = self.owners[&owner]
                .definitions
                .get()
                .ok_or_else(|| eyre!("Task '{name}' not found in {}", owner.display()))?;
            defs.visit(dir, name, &mut HashSet::new(), &mut done, &mut ordered)?;
        }
        Ok(ordered)
    }
}

impl Definitions {
    fn visit<'a>(
        &'a self,
        dir: &'a Path,
        name: &'a str,
        visiting: &mut HashSet<&'a str>,
        done: &mut HashSet<(&'a Path, &'a str)>,
        ordered: &mut Vec<Task<'a>>,
    ) -> Result<()> {
        if done.contains(&(dir, name)) {
            return Ok(());
        }
        if !visiting.insert(name) {
            bail!(
                "Task dependency cycle at '{name}' in {}",
                dir.join("Tupfile").display()
            );
        }
        let recipe = self.recipes.get(name).ok_or_else(|| {
            eyre!(
                "Task '{name}' not found in {}",
                dir.join("Tupfile").display()
            )
        })?;
        for dep in &recipe.dependencies {
            self.visit(dir, dep, visiting, done, ordered)?;
        }
        visiting.remove(name);
        done.insert((dir, name));
        ordered.push(Task {
            dir,
            name,
            env: &self.env,
            recipe,
        });
        Ok(())
    }
}
