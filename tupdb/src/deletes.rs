use rusqlite::{Connection, Result};
use std::path::PathBuf;
use tupdb_sql_macro::generate_prepared_statements;

generate_prepared_statements!("sql/deletes.sql");

pub trait LibSqlDeletes {
    fn delete_link(&self, id: i64) -> Result<usize>;
    fn delete_observed_input(&self, from_id: i64, to_id: i64) -> Result<usize>;
    fn delete_node_sha(&self, id: i64) -> Result<usize>;
    fn delete_messages(&self) -> Result<usize>;
    fn delete_monitored_by_generation_id(&self, id: i64) -> Result<usize>;
    fn unmark_modified(&self, id: i64) -> Result<usize>;
    fn delete_nodes(&self) -> Result<usize>;
    fn delete_links_for_deleted_nodes(&self) -> Result<usize>;
    fn deleted_generated_files(&self) -> Result<Vec<PathBuf>>;
    fn mark_orphan_dirgen_nodes(&self) -> Result<usize>;

    fn delete_stale_links(&self, tup_id: i64, generation: i64) -> Result<usize>;
    fn mark_unlinked_outputs(&self, tup_id: i64, generation: i64) -> Result<usize>;
    fn mark_retired_rules(&self, tup_id: i64) -> Result<usize>;

    fn mark_orphans_to_delete(&self) -> Result<()>;

    fn prune_delete_of_present_list(&self) -> Result<usize>;
    fn prune_delete_list(&self) -> Result<usize>;
    fn keep_only_rules_tasks_and_tupfs(&self) -> Result<usize>;

    /// Enrich DeleteList by adding nodes whose parent directory is already in DeleteList
    fn mark_dir_dependents_to_delete(&self) -> Result<usize>;

    /// Enrich DeleteList by adding nodes whose parent directories are missing from Node (orphaned dirid)
    fn mark_missing_dirs_to_delete(&self) -> Result<usize>;


    fn delete_orphaned_groups(&self) -> Result<()>;
    fn delete_orphaned_globs(&self) -> Result<()>;
}

impl LibSqlDeletes for Connection {
    fn delete_link(&self, id: i64) -> Result<usize> {
        let sz = self.delete_link_inner(id, id)?;
        log::debug!("Deleted {} row(s) from link", sz);
        Ok(sz)
    }

    fn delete_observed_input(&self, from_id: i64, to_id: i64) -> Result<usize> {
        self.delete_observed_input_inner(from_id, to_id)
    }

    fn delete_node_sha(&self, id: i64) -> Result<usize> {
        let sz = self.delete_node_sha_inner(id)?;
        log::debug!("Deleted {} row(s) from node_sha", sz);
        Ok(sz)
    }

    fn delete_messages(&self) -> Result<usize> {
        let sz = self.delete_messages_inner()?;
        log::debug!("Deleted {} rows from messages", sz);
        Ok(sz)
    }

    fn delete_monitored_by_generation_id(&self, id: i64) -> Result<usize> {
        let sz = self.delete_monitored_files_by_generation_id_inner(id)?;
        log::debug!("Deleted {} rows from monitored_files", sz);
        Ok(sz)
    }

    fn unmark_modified(&self, id: i64) -> Result<usize> {
        let rows_deleted = self.unmark_modified_inner(id)?;
        log::debug!("Deleted {} rows from modified", rows_deleted);
        Ok(rows_deleted)
    }

    fn delete_nodes(&self) -> Result<usize> {
        let sz = self.delete_nodes_inner()?;
        log::debug!("Deleted {} rows from nodes", sz);
        Ok(sz)
    }

    fn delete_links_for_deleted_nodes(&self) -> Result<usize> {
        self.delete_links_for_deleted_nodes_inner()
    }

    fn deleted_generated_files(&self) -> Result<Vec<PathBuf>> {
        let mut paths = Vec::new();
        self.for_each_deleted_generated_file_inner(|row| {
            paths.push(PathBuf::from(row.get::<_, String>(0)?));
            Ok(())
        })?;
        Ok(paths)
    }

    fn mark_orphan_dirgen_nodes(&self) -> Result<usize> {
        let sz = self.mark_orphan_dirgen_nodes_inner()?;
        log::debug!("Deleted {} orphan DirGen nodes", sz);
        Ok(sz)
    }

    fn delete_stale_links(&self, tup_id: i64, generation: i64) -> Result<usize> {
        let sz = self.delete_stale_links_inner(tup_id, generation)?;
        log::debug!(
            "Deleted {} link(s) not re-inserted for tupfile {}",
            sz,
            tup_id
        );
        Ok(sz)
    }
    fn mark_unlinked_outputs(&self, tup_id: i64, generation: i64) -> Result<usize> {
        self.mark_unlinked_outputs_inner(tup_id, generation)
    }

    fn mark_retired_rules(&self, tup_id: i64) -> Result<usize> {
        self.mark_retired_rules_inner(tup_id)
    }

    fn mark_orphans_to_delete(&self) -> Result<()> {
        self.delete_orphaned_rules_inner()?;
        self.delete_orphaned_genfiles_inner()?;
        log::debug!("Deleted orphaned rules and genfiles");
        Ok(())
    }

    fn prune_delete_of_present_list(&self) -> Result<usize> {
        let sz = self.prune_delete_list_of_present_inner()?;
        log::debug!("Deleted {} rows from delete_list_of_present", sz);
        Ok(sz)
    }
    fn prune_delete_list(&self) -> Result<usize> {
        let sz = self.prune_delete_list_inner()?;
        log::debug!("Deleted {} rows from delete_list", sz);
        Ok(sz)
    }

    fn keep_only_rules_tasks_and_tupfs(&self) -> Result<usize> {
        let sz = self.keep_only_rules_tasks_and_tupfs_inner()?;
        log::debug!("Deleted {} rows from modify_list_of_inputs_and_outputs", sz);
        Ok(sz)
    }
    fn mark_dir_dependents_to_delete(&self) -> Result<usize> {
        let sz = self.enrich_delete_list_with_dir_dependents_inner()?;
        log::debug!("Enriched DeleteList with {} children of deleted dirs", sz);
        Ok(sz)
    }
    fn mark_missing_dirs_to_delete(&self) -> Result<usize> {
        let sz = self.enrich_delete_list_for_missing_dirs_inner()?;
        log::debug!(
            "Enriched DeleteList with {} nodes having missing parent dirs",
            sz
        );
        Ok(sz)
    }

    fn delete_orphaned_groups(&self) -> Result<()> {
        let _ = self.delete_groups_with_no_ref_count_inner()?;
        Ok(())
    }

    fn delete_orphaned_globs(&self) -> Result<()> {
        let _ = self.delete_glob_with_no_ref_count_inner()?;
        Ok(())
    }
}
