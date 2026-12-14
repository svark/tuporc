-- name: insert_install_graph_node ->
-- # Parameters
-- param: parent: i64
INSERT INTO Node(dir,type,name,flags,display_str)
VALUES(:parent,10,'&install/'||hex(randomblob(16)),'i','');
-- <eos>

-- name: retire_install_command!
-- # Parameters
-- param: id: i64
UPDATE InstallCommand SET state='retired', reason='definition removed' WHERE id=:id;
-- <eos>

-- name: delete_install_command_inputs!
-- # Parameters
-- param: id: i64
DELETE FROM NormalLink WHERE to_id=:id AND srcid IS NULL;
-- <eos>

-- name: delete_install_change!
-- # Parameters
-- param: id: i64
DELETE FROM ChangeList WHERE id=:id;
-- <eos>

-- name: for_each_inactive_install_command&
SELECT c.id FROM InstallCommand c JOIN InstallTask t ON t.id=c.task
WHERE t.active=0 AND c.state!='retired';
-- <eos>

-- name: has_active_install_tasks?
-- # Parameters
-- param: owner_id: i64
-- returns: bool
SELECT EXISTS(SELECT 1 FROM InstallTask WHERE owner_id=:owner_id AND active);
-- <eos>

-- name: fetch_install_owner?
-- # Parameters
-- param: owner_id: i64
-- returns: (i64, String)
SELECT dir,name FROM Node WHERE id=:owner_id;
-- <eos>

-- name: fetch_install_task_id?
-- # Parameters
-- param: owner: &str
-- param: name: &str
-- returns: i64
SELECT id FROM InstallTask WHERE owner=:owner AND name=:name;
-- <eos>

-- name: upsert_install_task!
-- # Parameters
-- param: task: i64
-- param: owner_id: i64
-- param: owner: &str
-- param: dir: &str
-- param: name: &str
-- param: source: &str
-- param: line: i64
-- param: generation: i64
INSERT INTO InstallTask VALUES(:task,:owner_id,:owner,:dir,:name,:source,:line,:generation,1)
ON CONFLICT(id) DO UPDATE SET owner_id=excluded.owner_id, source=excluded.source,
line=excluded.line,generation=excluded.generation,active=1;
-- <eos>

-- name: delete_install_env!
-- # Parameters
-- param: task: i64
DELETE FROM InstallEnv WHERE task=:task;
-- <eos>

-- name: insert_install_env!
-- # Parameters
-- param: task: i64
-- param: key: &str
INSERT INTO InstallEnv VALUES(:task,:key);
-- <eos>

-- name: for_each_install_predecessor&
-- # Parameters
-- param: task: i64
SELECT dir,name FROM InstallPredecessor WHERE task=:task;
-- <eos>

-- name: delete_install_predecessors!
-- # Parameters
-- param: task: i64
DELETE FROM InstallPredecessor WHERE task=:task;
-- <eos>

-- name: insert_install_predecessor!
-- # Parameters
-- param: task: i64
-- param: dir: &str
-- param: name: &str
INSERT INTO InstallPredecessor(task,dir,name) VALUES(:task,:dir,:name);
-- <eos>

-- name: for_each_current_install_command&
-- # Parameters
-- param: task: i64
SELECT id,fingerprint FROM InstallCommand WHERE task=:task AND state!='retired' ORDER BY ordinal;
-- <eos>

-- name: upsert_install_command!
-- # Parameters
-- param: id: i64
-- param: task: i64
-- param: ordinal: i64
-- param: line: i64
-- param: script: &str
-- param: quiet: u8
-- param: ignore_error: u8
-- param: fingerprint: &str
-- param: reordered: u8
INSERT INTO InstallCommand(id,task,ordinal,line,script,quiet,ignore_error,fingerprint)
VALUES(:id,:task,:ordinal,:line,:script,:quiet,:ignore_error,:fingerprint)
ON CONFLICT(id) DO UPDATE SET ordinal=:ordinal,line=:line,script=:script,quiet=:quiet,ignore_error=:ignore_error,
fingerprint=:fingerprint,state=CASE WHEN :reordered OR fingerprint<>:fingerprint THEN 'dirty' ELSE state END,
reason=CASE WHEN :reordered THEN 'command order changed' WHEN fingerprint<>:fingerprint THEN 'command changed' ELSE reason END;
-- <eos>

-- name: deactivate_old_install_tasks!
-- # Parameters
-- param: owner: &str
-- param: generation: i64
UPDATE InstallTask SET active=0 WHERE owner=:owner AND generation<>:generation;
-- <eos>

-- name: invalidate_install_commands!
-- # Parameters
-- param: task: i64
-- param: why: &str
UPDATE InstallCommand SET state='dirty',reason=:why WHERE task=:task AND state!='retired';
-- <eos>

-- name: deactivate_deleted_install_tasks!
UPDATE InstallTask SET active=0 WHERE owner_id IN (SELECT id FROM DeleteList WHERE type=5);
-- <eos>

-- name: for_each_active_install_dependency&
SELECT p.task,p.dir,p.name,p.predecessor,t.owner,t.name,t.dir
FROM InstallPredecessor p JOIN InstallTask t ON t.id=p.task WHERE t.active;
-- <eos>

-- name: for_each_matching_install_task&
-- # Parameters
-- param: dir: &str
-- param: name: &str
-- param: base: &str
-- param: owner: &str
SELECT id FROM InstallTask WHERE active AND dir=:dir AND name=:name AND (:dir<>:base OR owner=:owner);
-- <eos>

-- name: bind_install_predecessor!
-- # Parameters
-- param: task: i64
-- param: dir: &str
-- param: name: &str
-- param: predecessor: i64
UPDATE InstallPredecessor SET predecessor=:predecessor WHERE task=:task AND dir=:dir AND name=:name;
-- <eos>

-- name: for_each_obsolete_install_destination&
SELECT n.id, d.name || '/' || n.name FROM Node n
JOIN ChangeList deleted ON deleted.id=n.id AND deleted.change=1
JOIN Node old ON old.id=n.srcid AND old.type=1 AND instr(old.flags,'i')>0
JOIN DirPathBuf d ON d.id=n.dir WHERE n.type=4;
-- <eos>

-- name: for_each_install_copy_script&
SELECT script FROM InstallCommand c JOIN InstallTask t ON t.id=c.task
WHERE t.active AND c.state!='retired' AND c.script LIKE 'tup-install-copy %';
-- <eos>

-- name: release_install_destination!
-- # Parameters
-- param: id: i64
UPDATE Node SET type=0,srcid=NULL WHERE id=:id;
-- <eos>

-- name: clear_install_destination_deletion!
-- # Parameters
-- param: id: i64
DELETE FROM ChangeList WHERE id=:id AND change=1;
-- <eos>

-- name: delete_superseded_install_links!
DELETE FROM NormalLink AS old WHERE old.srcid IS NULL
AND old.from_id IN (SELECT id FROM InstallCommand WHERE state='retired')
AND EXISTS (SELECT 1 FROM Node n JOIN NormalLink replacement
    ON replacement.to_id=n.id AND replacement.from_id=n.srcid
    WHERE n.id=old.to_id AND replacement.srcid IS NOT NULL AND n.type=4
    AND replacement.from_id<>old.from_id);
-- <eos>

-- name: protect_install_managed_deletions!
WITH RECURSIVE managed(id) AS (
    SELECT node FROM InstallOutput WHERE kind='file'
    UNION SELECT dir FROM Node JOIN managed ON Node.id=managed.id WHERE dir>0
) DELETE FROM ChangeList WHERE change=1 AND id IN (
    SELECT id FROM managed UNION SELECT id FROM InstallCommand UNION SELECT id FROM InstallTask);
-- <eos>
