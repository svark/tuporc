-- name: add_to_modify_list!
-- Add a node to the modify list
-- when node is already in delete list, keep it in delete list
-- # Parameters
-- param: id : i64 - id of the node to add
-- param: rtype : u8 - type of the node to add
INSERT INTO ChangeList(id, type, change)
Values (:id, :rtype, 0)
ON CONFLICT(id) DO UPDATE SET change = [:ModifyListChangeType:]
WHERE ChangeList.change <> [:UnbornListChangeType:];
-- <eos>

-- name: add_to_unborn_list!
-- Add a node to the unborn list
-- # Parameters
-- param: id : i64 - id of the node to add
-- param: rtype : u8 - type of the node to add
INSERT or REPLACE into ChangeList(id, type, change)
Values (:id, :rtype, [:UnbornListChangeType:])
;
-- <eos>

-- name: schedule_missing_outputs_inner!
-- Restore missing declared outputs to the build graph and schedule their producers and consumers.
WITH RECURSIVE
    missing_outputs(id, producer_id) AS (
        SELECT deleted.id, producer.id
        FROM DeleteList deleted
        JOIN NormalLink output ON output.to_id = deleted.id
        JOIN Node producer ON producer.id = output.from_id
        WHERE deleted.type IN (SELECT type_index FROM NodeType WHERE type IN ('GenF', 'DirGen'))
          AND producer.type = (SELECT type_index FROM NodeType WHERE type = 'Rule')
          AND NOT EXISTS (SELECT 1 FROM DeleteList WHERE id IN (producer.id, producer.srcid))
    ),
    output_dirs(id) AS (
        SELECT node.dir FROM missing_outputs JOIN Node node ON node.id = missing_outputs.id
        UNION
        SELECT dir.dir FROM output_dirs JOIN Node dir ON dir.id = output_dirs.id WHERE dir.dir > 0
    ),
    affected(id) AS (
        SELECT producer_id FROM missing_outputs
        UNION
        SELECT link.to_id
        FROM affected
        JOIN NormalLink link ON link.from_id = affected.id
        WHERE link.to_type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'GenF', 'Group', 'DirGen', 'Task'))
          AND (
              NOT EXISTS (SELECT 1 FROM DeleteList WHERE id = link.to_id)
              OR link.to_id IN (SELECT id FROM missing_outputs)
          )
    )
INSERT INTO ChangeList (id, type, change)
SELECT id, type, [:ModifyListChangeType:]
FROM Node
WHERE id IN (SELECT id FROM missing_outputs)
   OR id IN (SELECT output_dirs.id FROM output_dirs JOIN DeleteList deleted ON deleted.id = output_dirs.id)
   OR (type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task')) AND id IN (SELECT id FROM affected))
ON CONFLICT(id) DO UPDATE SET change = [:ModifyListChangeType:]
WHERE ChangeList.type IN (SELECT type_index FROM NodeType WHERE type IN ('GenF', 'DirGen', 'Dir'))
  AND ChangeList.change = [:DeleteListChangeType:];
-- <eos>

-- name: add_rules_with_changed_io_to_modify_list_inner!
-- Add all rules with modified (outside of build system) outputs to the modify list
-- BEGIN TRANSACTION;
Insert or IGNORE into ChangeList
SELECT n.srcid,
       (SELECT type FROM Node WHERE id = n.srcid),
       [:ModifyListChangeType:]  -- change type 0 - ModifyList
from Node n
         join ChangeList c on n.id = c.id
-- only consider rules with changed outputs (0=changed, 1=deleted and not 2=unborn)
where n.type = (SELECT type_index from NodeType where NodeType.type = 'GenF') AND c.change <> [:UnbornListChangeType:];

INSERT or
REPLACE
into ChangeList
SELECT nl.to_id,
       nl.to_type,
       [:DeleteListChangeType:] -- 1 indicates delete, sticky links trigger a delete on target rule if input to rule is in delete set
from NormalLink nl
         JOIN DeleteList dl on dl.id = nl.from_id
WHERE nl.to_type IN (SELECT type_index from NodeType where type = 'Rule' or type = 'Task') -- rule or task
  and nl.is_sticky = 1;

-- Follow outputs of dirty rules so a compile and its consumers run in the same build.
WITH RECURSIVE affected(id, type) AS (
    SELECT id, type
    FROM ModifyList
    WHERE type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task'))
    UNION
    SELECT link.to_id, link.to_type
    FROM NormalLink link
    JOIN ModifyList input ON input.id = link.from_id
    WHERE input.type <> (SELECT type_index FROM NodeType WHERE type = 'TupF')
      AND link.is_sticky = 0
      AND link.to_type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task'))
      AND NOT EXISTS (SELECT 1 FROM DeleteList WHERE id = link.to_id)
    UNION
    SELECT link.to_id, link.to_type
    FROM affected
    JOIN NormalLink link ON link.from_id = affected.id
    WHERE link.to_type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task', 'GenF', 'DirGen', 'Group'))
      AND NOT EXISTS (SELECT 1 FROM DeleteList WHERE id = link.to_id)
)
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT id, type, [:ModifyListChangeType:]
FROM affected
WHERE type IN (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task'));
-- COMMIT ;
-- <eos>

-- name: add_to_present_list!
-- Add a node to the present list
-- # Parameters
-- param: id : i64 - id of the node to add
-- param: rtype: u8 - type of the node to add
INSERT or IGNORE into PresentList(id, type)
Values (:id, :rtype);
-- <eos>

-- name: insert_link_inner!
-- Insert a link between two nodes
-- # Parameters
-- param: from_id : i64 - id of the node from which the link originates
-- param: to_id : i64 - id of the node to which the link points
-- param: is_sticky : u8 - whether the link is sticky
-- param: tup_id : i64 - id of the tupfile that created this link, -1 for NULL
-- param: to_type : u8 - type of the node to which the link points
-- param: generation: i64 - parse generation in which the link was seen
INSERT INTO NormalLink (from_id, to_id, is_sticky, srcid, to_type, last_seen_parse)
VALUES (:from_id, :to_id, :is_sticky, NULLIF(:tup_id, -1), :to_type, :generation)
ON CONFLICT (from_id, to_id) DO UPDATE
    SET is_sticky = :is_sticky,
        to_type = :to_type,
        srcid = excluded.srcid,
        last_seen_parse = excluded.last_seen_parse
    WHERE NormalLink.last_seen_parse <> excluded.last_seen_parse
       OR NormalLink.is_sticky <> excluded.is_sticky
       OR NormalLink.to_type IS NOT excluded.to_type
       OR NormalLink.srcid IS NOT excluded.srcid;
-- <eos>

-- name: insert_node_compact_inner ->
-- Insert a node into the database with minimal parameters
-- # Parameters
-- param: dir : i64 - id of the directory in which the node is located
-- param: name : &str - name of the node
-- param: mtime_ns : i64 - modification time of the node
-- param: rtype: u8 - type of the node
INSERT  into Node (dir, name, mtime_ns, type)
Values (:dir, :name, :mtime_ns, :rtype);
-- <eos>

-- name: insert_node_inner ->
-- Insert a node into the database
-- # Parameters
-- param: dir : i64 - id of the directory in which the node is located
-- param: name : &str - name of the node
-- param: mtime_ns : i64 - modification time of the node
-- param: rtype: u8 - type of the node
-- param: display_str : &str - string to display in the UI
-- param: flags : &str - flags for the node
-- param: srcid : i64 - id of tupfile or rule that created this node, -1 for NULL
INSERT into Node (dir, name, mtime_ns, type, display_str, flags, srcid)
Values (:dir, :name, :mtime_ns, :rtype, :display_str, :flags, NULLIF(:srcid, -1));
-- <eos>

-- name: insert_env_var_inner ->
-- Insert an environment variable into the database
-- # Parameters
-- param: name : &str - name of the Env variable
-- param: value : &str - value of the Env variable
INSERT into Node (dir, name, type, display_str)
VALUES (-2, :name, (SELECT type_index from NodeType where type = 'Env'), :value);

-- <eos>
-- name: update_mtime_ns!
-- Update the modification time of a node
-- # Parameters
-- param: mtime_ns : i64 - new modification time
-- param: id : i64 - id of the node to update
UPDATE Node
Set mtime_ns = :mtime_ns
where id = :id;
-- <eos>

-- name: update_node_type_raw!
-- Update node type
-- # Parameters
-- param: rtype: u8 - new type of the node
-- param: id : i64 - id of the node to update
UPDATE Node
Set type = :rtype
where id = :id;
-- <eos>

-- name: insert_or_replace_node_sha!
-- Insert or replace the sha of a node
-- # Parameters
-- param: id : i64 - id of the node
-- param: sha : &str - sha of the node
INSERT or
REPLACE
into NodeSha (id, sha)
Values (:id, :sha);

-- <eos>
-- name: update_node_dir!
-- Update the directory of a node
-- # Parameters
-- param: dir : i64 - new directory of the node
-- param: id : i64 - id of the node to update
UPDATE Node
Set dir = :dir
where id = :id;

-- <eos>
-- name: update_node_display_str!
-- Update the display string of a node
-- # Parameters
-- param: display_str : &str - new display string
-- param: id : i64 - id of the node to update
UPDATE Node
Set display_str = :display_str
where id = :id;

-- <eos>
-- name: update_node_flags!
-- Update the flags of a node
-- # Parameters
-- param: flags : &str - new flags
-- param: id : i64 - id of the node to update
UPDATE Node
Set flags = :flags
where id = :id;

-- <eos>
-- name: update_node_srcid!
-- Update the source id of a node
-- # Parameters
-- param: srcid : i64 - new source id
-- param: id : i64 - id of the node to update
UPDATE Node
Set srcid = NULLIF(:srcid, -1)
where id = :id;

-- <eos>
-- name: update_env_var!
-- Update the value of an environment variable
-- # Parameters
-- param: value : &str - new value of the environment variable
-- param: id : i64 - id of the environment variable to update
UPDATE Node
Set display_str = :value
where id = :id;

-- <eos>
-- name: clear_succeeded_rule_inner!
-- Remove a successfully verified rule from the modify list
-- # Parameters
-- param: rule_id : i64 - id of the successful rule
DELETE from ChangeList
where id = :rule_id
  and change = [:ModifyListChangeType:];

-- <eos>
-- name: insert_glob_watch_dir!
-- Insert a directory into the glob watch list
-- # Parameters
-- param: dir_id : i64 - id of the directory to insert
-- param: glob_id : i64 - id of the glob to insert
INSERT or IGNORE INTO NormalLink (from_id, to_id, is_sticky, srcid, to_type)
VALUES (:dir_id, :glob_id, 0,  :srcid,9);
-- <eos>

-- name: add_to_delete_list!
-- Add a node to the delete list
-- # Parameters
-- param: id : i64 - id of the node to add
-- param: rtype: u8 - type of the node to add
INSERT INTO ChangeList(id, type, change)
Values (:id, :rtype, 1)
ON CONFLICT(id) DO UPDATE SET change = [:DeleteListChangeType:]
where ChangeList.change <> [:UnbornListChangeType:];
-- <eos>

-- name: add_not_present_to_delete_list_inner!
-- Add all deleted files and folders and env vars to the delete list
INSERT INTO ChangeList (id, type, change)
SELECT Node.id, Node.type, [:DeleteListChangeType:]
FROM Node
         LEFT JOIN PresentList ON Node.id = PresentList.id
         INNER JOIN NodeType ON Node.type = NodeType.type_index
WHERE PresentList.id IS NULL
  AND (NodeType.class = 'FILE_SYS')
ON CONFLICT(id) DO UPDATE SET change = 1
WHERE ChangeList.change <> [:UnbornListChangeType:];
-- <eos>


-- name: add_message!
-- Add a message to the message table
-- # Parameters
-- param: message : &str - message to add
INSERT INTO MESSAGES (message)
VALUES (:message);

-- <eos>
-- name: insert_trace_inner!
-- Insert a process trace into the DynIO table
-- # Parameters
-- param: path_id : i64 - path of the trace
-- param: pid : i64 - process id
-- param: gen : i64 - generation id
-- param: typ : u8 - type of the trace
-- param: childcnt : i64 - number of children
INSERT INTO DYNIO (path_id, pid, gen, typ, childcnt)
VALUES (:path_id, :pid, :gen, :typ, :childcnt);
-- <eos>


-- name: save_parse_env!
-- # Parameters
-- param: tupfile : i64
-- param: inputs : &str
INSERT INTO TupfileParseEnv (tupfile, inputs) VALUES (:tupfile, :inputs)
ON CONFLICT(tupfile) DO UPDATE SET inputs=excluded.inputs;
-- <eos>

-- name: mark_export_dependents!
-- # Parameters
-- param: tupfile : i64
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT id, type, [:ModifyListChangeType:] FROM Node WHERE srcid = :tupfile AND type IN (1, 10);
-- <eos>

-- name: save_export_bindings!
-- # Parameters
-- param: tupfile : i64
-- param: bindings : &str
INSERT INTO TupfileExports (tupfile, bindings) VALUES (:tupfile, :bindings)
ON CONFLICT(tupfile) DO UPDATE SET bindings=excluded.bindings;
-- <eos>

-- name: mark_dependent_tupfiles_inner!
-- Enrich the modify list with tupfiles that use modified globs
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT nl.to_id, nl.to_type, [:ModifyListChangeType:]
from ChangeList cl
         INNER JOIN NormalLink nl on nl.from_id = cl.id
WHERE nl.to_type = (SELECT type_index FROM NodeType WHERE type = 'TupF');

-- <eos>
-- name: mark_dependent_tupfiles_of_tupfiles_inner!
-- Enrich the modify list with all rules that have modified outputs
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT nl.to_id, nl.to_type, [:ModifyListChangeType:]
from NormalLink nl
inner JOIN ChangeList cl on cl.id = nl.from_id
WHERE cl.type = (SELECT type_index FROM NodeType WHERE type = 'File')
AND   nl.to_type = (SELECT type_index FROM NodeType WHERE type = 'TupF');

-- <eos>

-- name: mark_dependent_tupfiles_of_glob_inner!
-- Enrich the modify list with all rules that have modified outputs
-- # Parameters
-- param: glob_id : i64 - id of the glob
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT nl.to_id, nl.to_type, [:ModifyListChangeType:]
from NormalLink nl
where nl.from_id = :glob_id
  AND nl.to_type = (SELECT type_index FROM NodeType WHERE type = 'TupF');
-- <eos>

-- name: prune_modifylist_of_non_rules_inner!
-- Parsed Tupfiles are unmarked individually. Keep deferred Tupfiles dirty.
DELETE
FROM ChangeList
WHERE type NOT IN
      (SELECT type_index FROM NodeType WHERE type IN ('Rule', 'Task'))
  AND change <> [:DeleteListChangeType:]
  AND NOT (
      change = [:ModifyListChangeType:]
      AND EXISTS (
          SELECT 1 FROM Node
          WHERE id = ChangeList.id
            AND type = (SELECT type_index FROM NodeType WHERE type = 'TupF')
      )
  );
-- <eos>
-- name: mark_rules_depending_on_modified_groups_inner!
-- Enrich the modify list with all rules that depend on modified groups
INSERT OR IGNORE INTO ChangeList (id, type, change)
SELECT nl.to_id, nl.to_type, [:ModifyListChangeType:]
from ChangeList cl
         INNER JOIN NormalLink nl on nl.from_id = cl.id
         INNER JOIN NormalLink nl2 on nl.to_id = nl2.from_id
WHERE nl.to_type = (SELECT type_index FROM NodeType WHERE type = 'Group')
  and nl2.to_type IN (SELECT type_index FROM NodeType WHERE type = 'Rule' or type = 'Task');
-- <eos>

-- name: insert_into_dirpathbuf_inner!
-- Insert a directory path into the DirPathBuf table
-- # Parameters
-- param: id : i64 - id of the directory
-- param: dir : i64 - id of the parent directory
-- param: name : &str - name of the directory
INSERT OR IGNORE INTO DirPathBuf (id, dir, name) VALUES (:id, :dir, :name);
-- <eos>
    
-- name: insert_monitored_inner!
-- Insert a monitored file into the database
-- # Parameters
-- param: name : &str - name of the file
-- param: generation_id : i64 - generation id of the file
-- param: event : i32 - event that triggered the monitoring (added or modified=1, deleted = 0)
INSERT INTO MONITORED_FILES (name, generation_id, event)
VALUES (:name, :generation_id, :event);
-- <eos>

-- name: mark_missing_not_deleted_inner!
-- Mark files that are missing but not marked as such
INSERT INTO ChangeList (id, type, change)
SELECT n.id, n.type, [:DeleteListChangeType:]
FROM Node n
         JOIN NodeType nt ON nt.type_index = n.type
         LEFT JOIN PresentList p ON p.id = n.id
WHERE nt.class = 'FILE_SYS'
  AND p.id IS NULL
ON CONFLICT(id) DO UPDATE SET change = 1
WHERE ChangeList.change <> [:UnbornListChangeType:];
-- <eos>
