use crate::db::{
    db_path_str, make_full_node, make_node, make_rule_node, make_task_node, make_tup_node, IOClass,
    Node, RowType,
};
use crate::error::{AnyError, DbResult, SqlResult};
use rusqlite::{ffi, OptionalExtension};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use tupdb_sql_macro::generate_prepared_statements;
use xxhash_rust::xxh3::Xxh3;

generate_prepared_statements!("sql/queries.sql");

fn internal_sqlite_error(e: AnyError) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(ffi::Error::new(21), Some(e.to_string()))
}
pub struct TraceEvent {
    pub path_id: i64,
    pub path: String,
    pub kind: u8,
}

pub struct OutputProducerConflict {
    pub output_name: String,
    pub output_id: i64,
    pub existing_rule_id: i64,
    pub new_rule_id: i64,
}

pub trait LibSqlQueries {
    fn fetch_tupfile_exports(&self, tupfile: i64) -> DbResult<Option<String>>;
    fn fetch_output_producer_conflict(
        &self,
        tup_id: i64,
        generation: i64,
    ) -> DbResult<Option<OutputProducerConflict>>;
    /// Fetch a node by its directory and name
    fn fetch_node_by_dir_and_name(&self, dir: i64, name: &str) -> DbResult<Node>;
    /// Fetch a node by its directory and name (including delete-marked rows)
    fn fetch_node_by_dir_and_name_raw(&self, dir: i64, name: &str) -> DbResult<Node>;

    /// Iterate over all tupfile nodes
    fn for_each_tupnode<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;

    fn for_each_gen_file<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;

    /// Fetch all rule nodes in a tupfile directory
    fn fetch_rule_nodes_by_dir(&self, dir: i64) -> DbResult<Vec<Node>>;
    fn fetch_task_nodes_by_dir(&self, dir: i64) -> DbResult<Vec<Node>>;
    /// Fetch a node by its id
    fn fetch_node_by_id(&self, id: i64) -> DbResult<Option<Node>>;
    /// Fetch a node by its id, including nodes in UnbornList or DeleteList
    fn fetch_node_by_id_raw(&self, id: i64) -> DbResult<Option<Node>>;
    /// Apply a function over a node with a given id
    fn for_node_with_id<F: FnMut(Node) -> DbResult<()>>(&self, id: i64, f: F) -> DbResult<()>;

    fn for_each_rule_output<F>(&self, rule_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;

    fn for_each_rule_input<F>(&self, rule_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;
    fn fetch_declared_prerequisites(&self, reader_id: i64) -> DbResult<HashSet<i64>>;
    fn has_declared_prerequisite(&self, reader_id: i64, writer_id: i64) -> DbResult<bool>;
    fn ordered_by_phase(&self, writer_id: i64, reader_id: i64) -> DbResult<bool>;
    fn fetch_dependency_group(
        &self,
        writer_id: i64,
        reader_id: i64,
    ) -> DbResult<Option<(i64, String, String, String)>>;
    fn fetch_observed_writers(&self, path: &str, reader_id: i64) -> DbResult<Vec<i64>>;
    fn fetch_file_readers(&self, file_id: i64, writer_id: i64) -> DbResult<Vec<i64>>;
    fn fetch_generated_input_writer(&self, file_id: i64, reader_id: i64) -> DbResult<Option<i64>>;
    fn fetch_node_srcid(&self, node_id: i64) -> DbResult<i64>;
    fn for_each_group_inputs<F>(&self, rule_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;

    fn for_each_modified_tupfile<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>;

    fn for_each_tupfile_parse_state<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(Node, bool, Option<String>) -> SqlResult<()>;

    fn for_each_subdirectory<F>(&self, dir_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(i64, String) -> SqlResult<()>;

    fn for_each_glob_dir<F>(&self, dir_id: i64, depth: i32, f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>;
    fn fetch_rules_to_run(&self) -> DbResult<Vec<Node>>;
    fn fetch_tasks_to_run(&self) -> DbResult<Vec<Node>>;

    fn fetch_rule_input_matching_group_name(
        &self,
        rule_id: i64,
        name: &str,
    ) -> DbResult<Option<i64>>;

    fn fetch_dirid_by_path<P: AsRef<Path>>(&self, path: P) -> DbResult<i64>;

    fn fetch_node_by_path<P: AsRef<Path>>(&self, path: P) -> DbResult<Node>;

    fn fetch_dirpath(&self, dir_id: i64) -> DbResult<PathBuf>;

    fn fetch_env(&self, env: &str) -> DbResult<(i64, String)>;

    fn fetch_saved_nodesha256(&self, glob_id: i64) -> DbResult<String>;

    fn fetch_glob_matches<F, P>(
        &self,
        non_pattern_prefix: P,
        glob_pattern: &str,
        f: F,
        file_type: i32,
    ) -> DbResult<()>
    where
        F: FnMut(Node) -> DbResult<()>,
        P: AsRef<Path>;

    fn compute_glob_sha(&self, glob_id: i64) -> DbResult<String>;

    fn hash_glob_matches(&self, directory: &Path, pattern: &str) -> DbResult<String> {
        let mut hasher = Xxh3::new();
        hasher.update(db_path_str(directory).as_bytes());
        self.fetch_glob_matches(
            directory,
            pattern,
            |node| {
                hasher.update(node.get_name().as_bytes());
                Ok(())
            },
            IOClass::File as _,
        )?;
        Ok(format!("{:016x}", hasher.digest()))
    }

    fn fetch_maybe_changed_globs<F: FnMut(i64) -> DbResult<()>>(&self, f: F) -> DbResult<()>;

    fn fetch_modified_globs(&self) -> DbResult<Vec<(i64, String)>>;

    fn fetch_io(&self, proc_id: i32) -> DbResult<Vec<(String, u8)>>;
    fn fetch_io_with_path_ids(
        &self,
        proc_id: i64,
        generation: Option<u32>,
    ) -> DbResult<Vec<TraceEvent>>;
    fn rule_inputs_with_origin(&self, rule_id: i64) -> DbResult<Vec<(Node, bool)>>;
    fn fetch_io_for_generation(&self, proc_id: i32, generation: u32)
        -> DbResult<Vec<(String, u8)>>;
    fn fetch_io_paths(&self, proc_id: i32, event_type: u8) -> DbResult<Vec<String>>;

    fn fetch_node_id_by_dir_and_name(&self, dir: i64, name: &str) -> DbResult<i64>;
    /// Fetch the id of a node (including delete-marked rows)
    fn fetch_node_id_by_dir_and_name_raw(&self, dir: i64, name: &str) -> DbResult<i64>;

    fn fetch_parent_rule(&self, node_id: i64) -> DbResult<i64>;

    fn fetch_node_name(&self, node_id: i64) -> DbResult<String>;

    fn fetch_closest_parent(&self, name: &str, dir: i64) -> DbResult<(i64, String)>;

    fn fetch_rules_by_dirid(&self, dir_id: i64) -> DbResult<Vec<Node>>;

    fn fetch_rules_by_dirid_cb<F>(&self, dir_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>;

    fn for_each_link<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32) -> DbResult<()>;

    fn for_each_link_with_origin<F>(&self, f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32, bool) -> DbResult<()>;

    fn for_each_build_graph_link<F>(&self, install_destinations: &str, f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32) -> DbResult<()>;

    fn fetch_flags(&self, rule_id: i64) -> DbResult<String>;

    fn fetch_monitored_files(&self, gen_id: i64) -> DbResult<Vec<(String, bool)>>;

    fn has_no_rules_task_or_globs(&self) -> DbResult<bool>;
    fn is_node_present(&self, node_id: i64) -> bool;

    fn for_each_rule_in_dir<F>(&self, dir_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>;
}
impl LibSqlQueries for rusqlite::Connection {
    fn fetch_output_producer_conflict(
        &self,
        tup_id: i64,
        generation: i64,
    ) -> DbResult<Option<OutputProducerConflict>> {
        let conflict = self.fetch_output_producer_conflict_inner(tup_id, generation, |row| {
            Ok(OutputProducerConflict {
                output_name: row.get(0)?,
                output_id: row.get(1)?,
                existing_rule_id: row.get(2)?,
                new_rule_id: row.get(3)?,
            })
        });
        match conflict {
            Ok(conflict) => Ok(Some(conflict)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn fetch_node_by_dir_and_name(&self, dir: i64, name: &str) -> DbResult<Node> {
        self.fetch_node_by_dir_and_name_inner(dir, name, |row| Ok(make_node(row)?))
            .map_err(Into::into)
    }

    fn fetch_node_by_dir_and_name_raw(&self, dir: i64, name: &str) -> DbResult<Node> {
        debug_assert!(dir >= 0, "directory id missing");
        self.fetch_node_by_dir_and_name_raw_inner(dir, name, |row| Ok(make_full_node(row)?))
            .map_err(Into::into)
    }

    fn for_each_tupnode<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        self.for_each_tupnode_inner(|row| {
            let node = make_tup_node(row)?;
            f(node)
        })
        .map_err(Into::into)
    }

    fn for_each_gen_file<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        self.for_each_gen_file_inner(|row| {
            let node = make_node(row)?;
            f(node)
        })
        .map_err(Into::into)
    }

    fn fetch_rule_nodes_by_dir(&self, dir: i64) -> DbResult<Vec<Node>> {
        let mut nodes = Vec::new();
        self.fetch_rule_nodes_by_dir_inner(dir, |row| {
            let node = make_rule_node(row)?;
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
    }
    fn fetch_task_nodes_by_dir(&self, dir: i64) -> DbResult<Vec<Node>> {
        let mut nodes = Vec::new();
        self.fetch_rule_nodes_by_dir_inner(dir, |row| {
            let node = make_task_node(row)?;
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
    }

    fn fetch_node_by_id(&self, id: i64) -> DbResult<Option<Node>> {
        let rows = self.fetch_node_by_id_inner(id, |row| Ok(make_node(row)?));
        match rows {
            Ok(node) => Ok(Some(node)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn fetch_node_by_id_raw(&self, id: i64) -> DbResult<Option<Node>> {
        let rows = self.fetch_node_by_id_raw_inner(id, |row| Ok(make_node(row)?));
        match rows {
            Ok(node) => Ok(Some(node)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn for_node_with_id<F: FnMut(Node) -> DbResult<()>>(&self, id: i64, f: F) -> DbResult<()> {
        self.fetch_node_by_id(id)?.map(f).unwrap_or(Ok(()))
    }

    fn for_each_rule_output<F>(&self, rule_id: i64, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        self.for_each_rule_output_inner(rule_id, |row| {
            let node = make_node(row)?;
            f(node)
        })?;
        Ok(())
    }

    fn for_each_rule_input<F>(&self, rule_id: i64, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        self.for_each_rule_input_inner(rule_id, |row| {
            let node = make_node(row)?;
            f(node)
        })?;
        Ok(())
    }

    fn fetch_declared_prerequisites(&self, reader_id: i64) -> DbResult<HashSet<i64>> {
        let mut ids = HashSet::new();
        self.for_each_declared_prerequisite_inner(reader_id, None, |row| {
            ids.insert(row.get(0)?);
            Ok(())
        })?;
        Ok(ids)
    }

    fn has_declared_prerequisite(&self, reader_id: i64, writer_id: i64) -> DbResult<bool> {
        let mut found = false;
        self.for_each_declared_prerequisite_inner(reader_id, Some(writer_id), |_| {
            found = true;
            Ok(())
        })?;
        Ok(found)
    }

    fn ordered_by_phase(&self, writer_id: i64, reader_id: i64) -> DbResult<bool> {
        Ok(self.ordered_by_phase_inner(writer_id, reader_id, |row| row.get(0))?)
    }

    fn fetch_dependency_group(
        &self,
        writer_id: i64,
        reader_id: i64,
    ) -> DbResult<Option<(i64, String, String, String)>> {
        Ok(self
            .fetch_dependency_group_inner(writer_id, reader_id, |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .optional()?)
    }

    fn fetch_observed_writers(&self, path: &str, reader_id: i64) -> DbResult<Vec<i64>> {
        let mut writers = Vec::new();
        self.for_each_observed_writer_inner(path, reader_id, |row| {
            writers.push(row.get(0)?);
            Ok(())
        })?;
        Ok(writers)
    }

    fn fetch_file_readers(&self, file_id: i64, writer_id: i64) -> DbResult<Vec<i64>> {
        let mut readers = Vec::new();
        self.for_each_file_reader_inner(file_id, writer_id, |row| {
            readers.push(row.get(0)?);
            Ok(())
        })?;
        Ok(readers)
    }

    fn fetch_generated_input_writer(&self, file_id: i64, reader_id: i64) -> DbResult<Option<i64>> {
        Ok(self
            .fetch_generated_input_writer_inner(file_id, reader_id, |row| row.get(0))
            .optional()?)
    }

    fn fetch_node_srcid(&self, node_id: i64) -> DbResult<i64> {
        let src_id = self.fetch_node_srcid_inner(node_id, |row| {
            let src_id: i64 = row.get(0)?;
            Ok(src_id)
        })?;
        Ok(src_id)
    }

    fn for_each_group_inputs<F>(&self, group_id: i64, f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        // same query as for_each_rule_input
        self.for_each_rule_input(group_id, f)
    }

    fn for_each_modified_tupfile<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node) -> SqlResult<()>,
    {
        self.for_each_modified_tupfile_inner(|row| f(make_tup_node(row)?))?;
        Ok(())
    }

    fn for_each_tupfile_parse_state<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(Node, bool, Option<String>) -> SqlResult<()>,
    {
        self.for_each_tupfile_parse_state_inner(|row| {
            let node = make_tup_node(row)?;
            f(node, row.get(3)?, row.get(4)?)
        })?;
        Ok(())
    }

    fn for_each_subdirectory<F>(&self, dir_id: i64, mut f: F) -> DbResult<()>
    where
        F: FnMut(i64, String) -> SqlResult<()>,
    {
        self.for_each_subdirectory_inner(dir_id, |row| {
            let dir_id: i64 = row.get(0)?;
            let name: String = row.get(1)?;
            f(dir_id, name)
        })?;
        Ok(())
    }

    fn for_each_glob_dir<F>(&self, dir_id: i64, depth: i32, mut f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>,
    {
        self.for_each_glob_dir_inner(dir_id, depth, |row| {
            let child_dirid: i64 = row.get(0)?;
            f(child_dirid).map_err(internal_sqlite_error)
        })?;
        Ok(())
    }

    fn fetch_rules_to_run(&self) -> DbResult<Vec<Node>> {
        let mut nodes = Vec::new();
        self.for_each_rule_to_run_no_targets_inner(|row| {
            let node = make_rule_node(row)?;
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
    }
    fn fetch_tasks_to_run(&self) -> DbResult<Vec<Node>> {
        let mut nodes = Vec::new();
        self.for_each_task_to_run_no_targets_inner(|row| {
            let node = make_task_node(row)?;
            nodes.push(node);
            Ok(())
        })?;
        Ok(nodes)
    }
    fn fetch_rule_input_matching_group_name(
        &self,
        rule_id: i64,
        name: &str,
    ) -> DbResult<Option<i64>> {
        let out = self.fetch_rule_input_matching_group_name_inner(rule_id, name, |r| {
            let id: i64 = r.get(0)?;
            Ok(id)
        });
        match out {
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
            Ok(o) => Ok(Some(o)),
        }
    }

    fn fetch_dirid_by_path<P: AsRef<Path>>(&self, path: P) -> DbResult<i64> {
        let path = db_path_str(path.as_ref());
        let dir_id = self.fetch_dirid_by_path_inner(path.as_str(), |row| {
            let dir_id = row.get(0)?;
            Ok(dir_id)
        })?;
        Ok(dir_id)
    }

    fn fetch_node_by_path<P: AsRef<Path>>(&self, path: P) -> DbResult<Node> {
        let parent = path.as_ref().parent().unwrap_or(Path::new("."));
        let name = path
            .as_ref()
            .file_name()
            .unwrap_or_default()
            .to_string_lossy();
        let dir_id = self.fetch_dirid_by_path(parent)?;
        let node = self.fetch_node_by_dir_and_name(dir_id, &name)?;
        Ok(node)
    }

    fn fetch_dirpath(&self, dir_id: i64) -> DbResult<PathBuf> {
        let dirpath = self.fetch_dirpath_by_dirid(dir_id, |row| {
            let path: String = row.get(0)?;
            Ok(path)
        })?;
        Ok(dirpath.into())
    }

    fn fetch_tupfile_exports(&self, tupfile: i64) -> DbResult<Option<String>> {
        Ok(self
            .fetch_export_bindings(tupfile, |row| row.get(0))
            .optional()?)
    }

    fn fetch_env(&self, env: &str) -> DbResult<(i64, String)> {
        let (env_id, env_value) = self.fetch_env_value(env, |row| {
            let env_id: i64 = row.get(0)?;
            let env_value: String = row.get(1)?;
            Ok((env_id, env_value))
        })?;
        Ok((env_id, env_value))
    }

    fn fetch_saved_nodesha256(&self, id: i64) -> DbResult<String> {
        let sha256 = self.fetch_node_sha_by_id(id, |row| {
            let sha256: String = row.get(0)?;
            Ok(sha256)
        })?;
        Ok(sha256)
    }
    fn fetch_glob_matches<F, P>(
        &self,
        no_pattern_dir: P,
        glob_pattern: &str,
        mut f: F,
        file_type: i32,
    ) -> DbResult<()>
    where
        F: FnMut(Node) -> DbResult<()>,
        P: AsRef<Path>,
    {
        let db_path = db_path_str(no_pattern_dir.as_ref());
        let glob_dirid = self.fetch_dirid_by_path(db_path.as_str()).unwrap_or(-1);
        if glob_dirid == -1 {
            return Ok(());
        }
        let path = Path::new(glob_pattern);
        let depth = path
            .parent()
            .map(|p| p.components().count())
            .unwrap_or_default();
        if depth >= 1 {
            let glob_file_pattern = path.file_name().unwrap().to_string_lossy();
            let parent_pattern = path.parent().unwrap();
            let recursive = parent_pattern
                .components()
                .any(|part| part.as_os_str() == "**");
            let (max_depth, glob_dir_pattern) = if recursive {
                // The parser applies the full path pattern to these candidates.
                (i64::MAX, std::borrow::Cow::Borrowed("*"))
            } else {
                ((depth + 1) as i64, parent_pattern.to_string_lossy())
            };
            self.for_each_glob_match_inner(
                glob_dirid,
                max_depth,
                glob_file_pattern.as_ref(),
                glob_dir_pattern.as_ref(),
                |row| {
                    let node = make_node(row)?;
                    let node_row_type = node.get_type();
                    if match node_row_type {
                        RowType::File | RowType::GenF if file_type == 0 || file_type == 2 => true,
                        RowType::Dir | RowType::DirGen if file_type == 1 || file_type == 2 => true,
                        _ => false,
                    } {
                        f(node).map_err(internal_sqlite_error)?;
                    }
                    Ok(())
                },
            )?;
        } else {
            self.for_each_shallow_glob_match_inner(glob_dirid, glob_pattern, |row| {
                let node = make_node(row)?;
                f(node).map_err(internal_sqlite_error)?;
                Ok(())
            })?;
        }
        Ok(())
    }
    fn compute_glob_sha(&self, glob_id: i64) -> DbResult<String> {
        let Some(glob) = self.fetch_node_by_id(glob_id)? else {
            return Ok(String::new());
        };
        self.hash_glob_matches(&self.fetch_dirpath(glob.get_dir())?, glob.get_name())
    }
    fn fetch_maybe_changed_globs<F: FnMut(i64) -> DbResult<()>>(&self, mut f: F) -> DbResult<()> {
        self.fetch_maybe_changed_globs_inner(|row| {
            f(row.get(0)?).map_err(internal_sqlite_error)?;
            Ok(())
        })
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok::<(), AnyError>(()),
            e => Err(e.into()),
        })
    }
    fn fetch_modified_globs(&self) -> DbResult<Vec<(i64, String)>> {
        let mut modified_glob_ids = Vec::new();
        self.fetch_maybe_changed_globs(|glob_id| {
            let sha = self.compute_glob_sha(glob_id)?;
            let old_sha = self.fetch_saved_nodesha256(glob_id).ok();
            if let Some(old_sha) = old_sha {
                if sha.ne(&old_sha) {
                    modified_glob_ids.push((glob_id, sha));
                }
            }
            Ok(())
        })?;
        Ok(modified_glob_ids)
    }
    fn fetch_io_paths(&self, proc_id: i32, event_type: u8) -> DbResult<Vec<String>> {
        let mut paths = Vec::new();
        self.fetch_io_paths_by_type(proc_id, event_type, |row| {
            paths.push(row.get(0)?);
            Ok(())
        })?;
        Ok(paths)
    }

    fn rule_inputs_with_origin(&self, rule_id: i64) -> DbResult<Vec<(Node, bool)>> {
        let mut inputs = Vec::new();
        self.for_each_rule_input_inner(rule_id, |row| {
            inputs.push((make_node(row)?, row.get("observed")?));
            Ok(())
        })?;
        Ok(inputs)
    }

    fn fetch_io_with_path_ids(
        &self,
        proc_id: i64,
        generation: Option<u32>,
    ) -> DbResult<Vec<TraceEvent>> {
        let mut events = Vec::new();
        let mut collect = |row: &rusqlite::Row<'_>| {
            events.push(TraceEvent {
                path: row.get(0)?,
                kind: row.get(1)?,
                path_id: row.get(2)?,
            });
            Ok(())
        };
        match generation {
            Some(generation) => {
                self.fetch_io_entries_for_generation(proc_id, i64::from(generation), &mut collect)?
            }
            None => self.fetch_io_entries(proc_id, &mut collect)?,
        };
        Ok(events)
    }

    fn fetch_io(&self, proc_id: i32) -> DbResult<Vec<(String, u8)>> {
        let mut events = Vec::new();
        self.fetch_io_entries(i64::from(proc_id), |row| {
            events.push((row.get(0)?, row.get(1)?));
            Ok(())
        })?;
        Ok(events)
    }

    fn fetch_io_for_generation(
        &self,
        proc_id: i32,
        generation: u32,
    ) -> DbResult<Vec<(String, u8)>> {
        let mut events = Vec::new();
        self.fetch_io_entries_for_generation(i64::from(proc_id), i64::from(generation), |row| {
            events.push((row.get(0)?, row.get(1)?));
            Ok(())
        })?;
        Ok(events)
    }

    fn fetch_node_id_by_dir_and_name(&self, dir: i64, name: &str) -> DbResult<i64> {
        let id = self.fetch_node_id_by_dir_and_name_inner(dir, name, |row| {
            let id: i64 = row.get(0)?;
            Ok(id)
        })?;
        Ok(id)
    }

    fn fetch_node_id_by_dir_and_name_raw(&self, dir: i64, name: &str) -> DbResult<i64> {
        let id = self.fetch_node_id_by_dir_and_name_raw_inner(dir, name, |row| {
            let id: i64 = row.get(0)?;
            Ok(id)
        })?;
        Ok(id)
    }
    fn fetch_parent_rule(&self, node_id: i64) -> DbResult<i64> {
        let rule_id = self.fetch_parent_rule_of_node_inner(node_id, |row| {
            let rule_id = row.get(0)?;
            Ok(rule_id)
        })?;
        Ok(rule_id)
    }

    fn fetch_node_name(&self, node_id: i64) -> DbResult<String> {
        let name = self.fetch_node_name_by_id_inner(node_id, |row| {
            let name = row.get(0)?;
            Ok(name)
        })?;
        Ok(name)
    }

    fn fetch_closest_parent(&self, inname: &str, indir: i64) -> DbResult<(i64, String)> {
        let (dir, name) = self.fetch_closest_parent_inner(inname, indir, |row| {
            let name = row.get(0)?;
            let dir: i64 = row.get(1)?;
            Ok((dir, name))
        })?;
        Ok((dir, name))
    }

    fn fetch_rules_by_dirid(&self, dir_id: i64) -> DbResult<Vec<Node>> {
        let mut nodes = Vec::new();
        self.fetch_rule_nodes_by_dir_inner(dir_id, |row| {
            nodes.push(make_rule_node(row)?);
            Ok(())
        })?;
        Ok(nodes)
    }
    fn fetch_rules_by_dirid_cb<F>(&self, dir_id: i64, mut f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>,
    {
        self.fetch_rule_nodes_by_dir_inner(dir_id, |row| {
            f(row.get(0)?).map_err(internal_sqlite_error)?;
            Ok(())
        })?;
        Ok(())
    }

    fn for_each_link<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32) -> DbResult<()>,
    {
        self.for_each_link_with_origin(|from, to, _| f(from, to))
    }

    fn for_each_link_with_origin<F>(&self, mut f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32, bool) -> DbResult<()>,
    {
        self.for_each_link_inner(|row| {
            let from: i32 = row.get(0)?;
            let to: i32 = row.get(1)?;
            let observed: bool = row.get(2)?;
            f(from, to, observed).map_err(internal_sqlite_error)?;
            Ok(())
        })?;
        Ok(())
    }

    fn for_each_build_graph_link<F>(&self, install_destinations: &str, mut f: F) -> DbResult<()>
    where
        F: FnMut(i32, i32) -> DbResult<()>,
    {
        self.for_each_build_graph_link_inner(install_destinations, |row| {
            f(row.get(0)?, row.get(1)?).map_err(internal_sqlite_error)
        })?;
        Ok(())
    }

    fn fetch_flags(&self, rule_id: i64) -> DbResult<String> {
        let flags = self.fetch_node_flags_inner(rule_id, |row| {
            let flags: String = row.get(0)?;
            Ok(flags)
        })?;
        Ok(flags)
    }

    fn fetch_monitored_files(&self, gen_id: i64) -> DbResult<Vec<(String, bool)>> {
        let mut files = Vec::new();
        self.fetch_monitored_files_inner(gen_id, |row| {
            let file: String = row.get(0)?;
            let event: i32 = row.get(1)?;
            let is_added = event != 0;
            files.push((file, is_added));
            Ok(())
        })?;
        Ok(files)
    }

    fn has_no_rules_task_or_globs(&self) -> DbResult<bool> {
        match self.has_rules_tasks_or_globs_inner(|_r: &rusqlite::Row| Ok(())) {
            Ok(_) => Ok(false), // found at least one row
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(true),
            Err(e) => Err(e.into()),
        }
    }
    fn is_node_present(&self, node_id: i64) -> bool {
        let has_node: bool = self
            .is_node_present_inner(node_id, |row| {
                let count: i64 = row.get(0)?;
                Ok(count == 1)
            })
            .unwrap_or_default();
        has_node
    }

    fn for_each_rule_in_dir<F>(&self, dir_id: i64, mut f: F) -> DbResult<()>
    where
        F: FnMut(i64) -> DbResult<()>,
    {
        self.for_each_rule_in_dir_inner(dir_id, |row| {
            let rule_node_id: i64 = row.get(0)?;
            f(rule_node_id).map_err(internal_sqlite_error)?;
            Ok(())
        })?;
        Ok(())
    }
}
