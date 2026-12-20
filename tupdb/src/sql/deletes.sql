-- name: delete_node_inner!
-- Delete a node from the database
-- # Parameters
-- param: id : i64 - id of the node to delete
DELETE
FROM Node
WHERE id = :id;
-- <eos>

-- name: delete_node_sha_inner!
-- Delete a node sha from the database
-- # Parameters
-- param: id : i64 - id of the node whose sha we want to delete
DELETE
FROM NodeSha
WHERE id = :id;
-- <eos>

-- name: delete_link_inner!
-- Delete a link from the database by from or to id of a rule
-- # Parameters
-- param: from_id : i64 - id of the node to delete
-- param: to_id : i64 - id of the node to delete
DELETE
from NormalLink
where from_id = :from_id
   or to_id = :to_id;
-- <eos>

-- name: delete_observed_input_inner!
-- Delete one observed input while preserving declared and sticky links.
-- # Parameters
-- param: from_id : i64 - input node id
-- param: to_id : i64 - consumer node id
DELETE FROM NormalLink
WHERE from_id = :from_id AND to_id = :to_id
  AND srcid IS NULL AND is_sticky = 0 AND to_type IN (1, 10);
-- <eos>

-- name: delete_monitored_files_by_generation_id_inner!
-- Delete all monitored files with generation id less than the given generation id
-- # Parameters
-- param: generation_id : i64 - generation id
DELETE
from MONITORED_FILES
where generation_id < :generation_id;
-- <eos>

-- name: delete_from_dirpathbuf_inner!
-- Delete a directory from the directory path buffer
-- # Parameters
-- param: dir_id : i64 - id of the directory to delete
DELETE
from DirPathBuf
where id = :dir_id;
-- <eos>

-- name: delete_from_modifylist_inner!
-- Delete a glob from the modify list
-- # Parameters
-- param: id : i64 - id of the node to delete
DELETE
from ChangeList
where id = :id
  and change = [:ModifyListChangeType:];
-- <eos>

-- name: delete_links_for_deleted_nodes_inner!
-- Remove links involving deleted nodes and links owned by deleted Tupfiles.
-- # Parameters
DELETE
FROM NormalLink
WHERE from_id IN (SELECT id FROM DeleteList)
   OR to_id IN (SELECT id FROM DeleteList)
   OR srcid IN (SELECT id FROM DeleteList WHERE type = (SELECT type_index FROM NodeType WHERE type = 'TupF'));
-- <eos>

-- name: delete_from_delete_list_inner!
-- Delete a node from the delete list
-- # Parameters
-- param: id : i64 - id of the node to delete
DELETE
from ChangeList
where id = :id
  and change = [:DeleteListChangeType:];
-- <eos>


-- name: prune_delete_list_of_present_inner!
-- Prune the delete list of PresentList
-- # Parameters
DELETE
from ChangeList
where EXISTS (SELECT 1 from PresentList as P where P.id = ChangeList.id)
  and change = [:DeleteListChangeType:];
-- <eos>

-- name: prune_delete_list_inner!
-- Prune the delete list
-- # Parameters
DELETE
from ChangeList where change = [:DeleteListChangeType:];
-- <eos>

-- name: delete_stale_links_inner!
-- Delete links for a Tupfile that were not seen during its latest parse.
-- # Parameters
-- param: tup_id : i64 - id of the tupfile
-- param: generation : i64 - parse generation for the tupfile
DELETE FROM NormalLink
WHERE srcid = :tup_id AND last_seen_parse <> :generation;
-- <eos>

-- name: mark_unlinked_outputs_inner!
-- Mark outputs no longer declared by rules from the reparsed Tupfile.
-- # Parameters
-- param: tup_id : i64 - id of the reparsed Tupfile
-- param: generation : i64 - parse generation for the Tupfile
INSERT OR REPLACE INTO ChangeList (id, type, change)
SELECT DISTINCT output.id, output.type, [:DeleteListChangeType:]
FROM NormalLink AS obsolete
JOIN Node AS output ON output.id = obsolete.to_id
WHERE obsolete.srcid = :tup_id
  AND obsolete.last_seen_parse <> :generation
  AND obsolete.to_type = output.type
  AND output.type = (SELECT type_index FROM NodeType WHERE type = 'GenF')
  AND NOT EXISTS (
      SELECT 1 FROM NormalLink AS link
      WHERE link.to_id = output.id AND link.to_type = output.type
        AND (link.srcid IS NOT :tup_id OR link.last_seen_parse = :generation)
  );
-- <eos>

-- name: mark_retired_rules_inner!
-- Mark rules and tasks from a reparsed Tupfile that were not reinserted
-- # Parameters
-- param: tup_id : i64 - id of the reparsed Tupfile
INSERT OR REPLACE INTO ChangeList (id, type, change)
SELECT n.id, n.type, [:DeleteListChangeType:]
FROM Node n
WHERE n.srcid = :tup_id AND n.type IN (1, 10)
  AND NOT EXISTS (SELECT 1 FROM PresentList p WHERE p.id = n.id);
-- <eos>

-- name: enrich_delete_list_for_missing_dirs_inner!
-- Add all FILE_SYS nodes whose parent directory id does not exist to ChangeList (change=1)
-- This captures orphans created when a directory row was deleted without cascading to children.
INSERT OR REPLACE INTO ChangeList (id, type, change)
SELECT n.id, n.type, [:DeleteListChangeType:]
FROM Node n
         LEFT JOIN Node d ON d.id = n.dir
         JOIN NodeType nt ON nt.type_index = n.type
WHERE d.id IS NULL
  AND nt.class = 'FILE_SYS'
-- do not mark the root row
  AND NOT (n.dir = 0 AND n.name = '.');
-- <eos>

-- name: enrich_delete_list_with_dir_dependents_inner!
-- Add nodes whose parent directory is marked for deletion into ChangeList (change=1)
INSERT OR REPLACE INTO ChangeList(id, type, change)
SELECT n.id,
       n.type,
       [:DeleteListChangeType:]
FROM Node n
         JOIN ChangeList d ON d.change = [:DeleteListChangeType:] AND n.dir = d.id;
-- <eos>
    
-- name: delete_orphaned_rules_inner!
-- Delete all nodes orphaned by deletion of their source tupfile or rule
-- # Parameters
insert or
REPLACE
into ChangeList(id, type, change)
SELECT n.id, n.type, [:DeleteListChangeType:]
from Node n
         JOIN ChangeList dl on dl.change = [:DeleteListChangeType:] AND n.srcid = dl.id
where n.type IN (SELECT type_index from NodeType where type IN ('Rule', 'Task'))
  and dl.type = (SELECT type_index from NodeType where type = 'TupF');
-- <eos>

-- name: delete_orphaned_genfiles_inner!
-- Delete all nodes orphaned by deletion of their source rule
INSERT or
REPLACE
into ChangeList(id, type, change)
SELECT DISTINCT output.id, output.type, [:DeleteListChangeType:]
FROM DeleteList AS deleted
JOIN NormalLink AS old ON old.from_id = deleted.id
JOIN Node AS output ON output.id = old.to_id
WHERE deleted.type = (SELECT type_index FROM NodeType WHERE type = 'Rule')
  AND old.to_type = output.type
  AND output.type = (SELECT type_index FROM NodeType WHERE type = 'GenF')
  AND NOT EXISTS (
      SELECT 1 FROM NormalLink AS link
      WHERE link.to_id = output.id AND link.to_type = output.type
        AND link.from_id NOT IN (SELECT id FROM DeleteList)
  );

-- <eos>

-- name: for_each_deleted_generated_file_inner&
-- Resolve paths through raw directory rows, including directories marked for deletion.
-- # Parameters
WITH RECURSIVE paths(dir, path) AS (
    SELECT n.dir, n.name
    FROM DeleteList AS deleted
    JOIN Node AS n ON n.id = deleted.id
    WHERE n.type = (SELECT type_index FROM NodeType WHERE type = 'GenF')
    UNION ALL
    SELECT parent.dir, parent.name || '/' || paths.path
    FROM paths
    JOIN Node AS parent ON parent.id = paths.dir
    WHERE parent.id <> 1
)
SELECT path FROM paths WHERE dir = 1;

-- <eos>

-- name: delete_nodes_inner!
-- Delete all nodes from the delete list
DELETE
from Node
where id in (SELECT id from ChangeList where change = [:DeleteListChangeType:]);

-- <eos>
-- name: unmark_modified_inner!
-- Delete all entries from the ModifyList table
-- # Parameters
-- param: id : i64 - id of the node to delete
DELETE
from ChangeList
where change = [:ModifyListChangeType:]
  and id = :id;

-- <eos>
-- name: delete_monitored_files_inner!
-- Delete all entries from the MonitoredFiles table
DELETE
from Monitored_Files;
-- <eos>

-- name: delete_messages_inner!
-- Delete all entries from the Messages table
DELETE
from Messages;
-- <eos>

-- name: delete_groups_with_no_ref_count_inner!
-- If no rule found writing to or reading from a group then delete the group
INSERT or REPLACE  INTO ChangeList (id, type, change)
SELECT Node.id, Node.type, [:DeleteListChangeType:]
FROM Node
WHERE type = (SELECT type_index FROM NodeType WHERE type = 'Group')
  AND NOT EXISTS (SELECT 1
                  FROM NormalLink
                  WHERE Node.id = NormalLink.to_id
                     or Node.id = NormalLink.from_id);
-- <eos>

-- name: delete_glob_with_no_ref_count_inner!
-- Count the number of tupfiles reading from a glob and delete the glob if the count is 0
INSERT or REPLACE  INTO ChangeList (id, type, change)
SELECT Node.id, Node.type, [:DeleteListChangeType:]
FROM Node
WHERE type = (SELECT type_index FROM NodeType WHERE type = 'Glob')
  AND NOT EXISTS (SELECT 1
                  FROM LiveNormalLink
                  WHERE Node.id = LiveNormalLink.from_id);
-- <eos>

-- name: mark_orphan_dirgen_nodes_inner!
-- Delete DirGen nodes that are orphaned (no non-DirGen descendants)
WITH RECURSIVE
    has_non_dirgen_descendant(id) AS (
        SELECT id FROM LiveNode WHERE type != (SELECT type_index FROM NodeType WHERE type = 'DirGen')
        UNION
        SELECT n.dir
        FROM LiveNode n
                 JOIN has_non_dirgen_descendant ON n.id = has_non_dirgen_descendant.id
        WHERE n.id != 0
    ),
    orphan_dirgens AS (
        SELECT ld.id, ld.type
        FROM LiveNode ld
        WHERE ld.type = (SELECT type_index FROM NodeType WHERE type = 'DirGen')
          AND NOT EXISTS (
                SELECT 1
                FROM has_non_dirgen_descendant h
                WHERE h.id = ld.id
            )
    )
Insert or REPLACE
into ChangeList(id, type, change)
SELECT id, type, [:DeleteListChangeType:] from orphan_dirgens;
-- <eos>

-- name: keep_only_rules_tasks_and_tupfs_inner!
-- Prune the modify list of inputs and outputs of rules that are already in the modify list
-- Call this after the dependent rules have been added to the modify list or delete list
DELETE
FROM ChangeList
where change = [:ModifyListChangeType:]
  AND type NOT IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task'))
  AND NOT EXISTS (
      SELECT 1 FROM Node
      WHERE id = ChangeList.id
        AND type = (SELECT type_index FROM NodeType WHERE type = 'TupF')
  );
-- <eos>
