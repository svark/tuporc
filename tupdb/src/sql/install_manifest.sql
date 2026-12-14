-- name: find_install_child?
-- # Parameters
-- param: parent: i64
-- param: name: &str
-- returns: (i64, i64, Option<i64>)
SELECT id,type,srcid FROM Node WHERE dir=:parent AND name=:name;
-- <eos>

-- name: find_install_child_nocase?
-- # Parameters
-- param: parent: i64
-- param: name: &str
-- returns: (i64, i64, Option<i64>)
SELECT id,type,srcid FROM Node WHERE dir=:parent AND name=:name COLLATE NOCASE
ORDER BY name=:name DESC LIMIT 1;
-- <eos>

-- name: insert_install_path_node ->
-- # Parameters
-- param: parent: i64
-- param: name: &str
-- param: kind: i64
-- param: mtime: i64
-- param: owner: Option<i64>
INSERT INTO Node(dir,name,type,mtime_ns,srcid) VALUES(:parent,:name,:kind,:mtime,:owner);
-- <eos>

-- name: claim_install_path_node!
-- # Parameters
-- param: id: i64
-- param: command: i64
-- param: mtime: i64
UPDATE Node SET type=4,srcid=:command,mtime_ns=:mtime WHERE id=:id;
-- <eos>

-- name: install_edge_would_cycle?
-- # Parameters
-- param: from_id: i64
-- param: to_id: i64
-- returns: bool
WITH RECURSIVE children(id) AS (SELECT :to_id UNION SELECT to_id FROM NormalLink JOIN children ON id=from_id)
SELECT EXISTS(SELECT 1 FROM children WHERE id=:from_id);
-- <eos>

-- name: insert_install_edge!
-- # Parameters
-- param: from_id: i64
-- param: to_id: i64
-- param: kind: i64
INSERT OR IGNORE INTO NormalLink(from_id,to_id,to_type,is_sticky) VALUES(:from_id,:to_id,:kind,0);
-- <eos>

-- name: for_each_install_output&
-- # Parameters
-- param: command: i64
SELECT path,kind,signature,node FROM InstallOutput WHERE command=:command;
-- <eos>

-- name: fetch_install_command_status?
-- # Parameters
-- param: id: i64
-- returns: (String, String, Option<String>)
SELECT state,reason,successful_fingerprint FROM InstallCommand WHERE id=:id;
-- <eos>

-- name: for_each_install_input_signature&
-- # Parameters
-- param: command: i64
SELECT path,signature FROM InstallInput WHERE command=:command;
-- <eos>

-- name: for_each_install_watch_digest&
-- # Parameters
-- param: command: i64
SELECT r.path,w.digest FROM InstallWatch w JOIN InstallRoot r ON r.id=w.root WHERE w.command=:command;
-- <eos>

-- name: for_each_install_partial_signature&
-- # Parameters
-- param: command: i64
SELECT path,signature FROM InstallPartial WHERE command=:command;
-- <eos>

-- name: interrupt_install_attempts!
-- # Parameters
-- param: command: i64
UPDATE InstallAttempt SET state='interrupted' WHERE command=:command AND state='running';
-- <eos>

-- name: insert_install_attempt ->
-- # Parameters
-- param: command: i64
-- param: reason: &str
INSERT INTO InstallAttempt(command,state,reason) VALUES(:command,'running',:reason);
-- <eos>

-- name: start_install_command!
-- # Parameters
-- param: id: i64
-- param: reason: &str
-- param: fingerprint: &str
UPDATE InstallCommand SET state='running',reason=:reason,fingerprint=:fingerprint WHERE id=:id;
-- <eos>

-- name: set_install_attempt_pending!
-- # Parameters
-- param: id: i64
-- param: pending: &str
UPDATE InstallAttempt SET pending=:pending WHERE id=:id;
-- <eos>

-- name: upsert_install_partial!
-- # Parameters
-- param: command: i64
-- param: path: &str
-- param: signature: &str
INSERT OR REPLACE INTO InstallPartial VALUES(:command,:path,:signature);
-- <eos>

-- name: fail_install_command!
-- # Parameters
-- param: id: i64
-- param: reason: &str
UPDATE InstallCommand SET state='failed',reason=:reason WHERE id=:id;
-- <eos>

-- name: fail_install_attempt!
-- # Parameters
-- param: id: i64
-- param: reason: &str
UPDATE InstallAttempt SET state='failed',reason=:reason WHERE id=:id;
-- <eos>

-- name: is_install_command?
-- # Parameters
-- param: id: i64
-- returns: bool
SELECT EXISTS(SELECT 1 FROM InstallCommand WHERE id=:id);
-- <eos>

-- name: fetch_install_output_owner?
-- # Parameters
-- param: path: &str
-- returns: (i64, String, String, String, u32)
SELECT o.command,x.state,t.name,t.source,x.line FROM InstallOutput o
JOIN InstallCommand x ON x.id=o.command JOIN InstallTask t ON t.id=x.task WHERE o.path=:path AND o.kind='file';
-- <eos>

-- name: mark_install_attempt_uncertain!
-- # Parameters
-- param: id: i64
-- param: reason: &str
UPDATE InstallAttempt SET state='uncertain',reason=:reason WHERE id=:id;
-- <eos>

-- name: mark_install_command_uncertain!
-- # Parameters
-- param: id: i64
-- param: reason: &str
UPDATE InstallCommand SET state='uncertain',reason=:reason WHERE id=:id;
-- <eos>

-- name: delete_install_input_edges!
-- # Parameters
-- param: command: i64
DELETE FROM NormalLink WHERE to_id=:command AND srcid IS NULL AND from_id IN (SELECT node FROM InstallInput WHERE command=:command);
-- <eos>

-- name: delete_install_inputs!
-- # Parameters
-- param: command: i64
DELETE FROM InstallInput WHERE command=:command;
-- <eos>

-- name: for_each_install_input_path&
-- # Parameters
-- param: command: i64
SELECT path FROM InstallInput WHERE command=:command;
-- <eos>

-- name: mark_install_input_missing!
-- # Parameters
-- param: command: i64
-- param: path: &str
-- param: generation: i64
UPDATE InstallInput SET signature='missing',generation=:generation WHERE command=:command AND path=:path;
-- <eos>

-- name: for_each_install_watch_path&
-- # Parameters
-- param: command: i64
SELECT path FROM InstallRoot WHERE id IN (SELECT root FROM InstallWatch WHERE command=:command);
-- <eos>

-- name: delete_install_watches!
-- # Parameters
-- param: command: i64
DELETE FROM InstallWatch WHERE command=:command;
-- <eos>

-- name: upsert_install_input!
-- # Parameters
-- param: command: i64
-- param: node: i64
-- param: path: &str
-- param: kind: i64
-- param: signature: &str
-- param: generation: i64
INSERT OR REPLACE INTO InstallInput VALUES(:command,:node,:path,:kind,:signature,:generation);
-- <eos>

-- name: insert_install_root!
-- # Parameters
-- param: path: &str
INSERT OR IGNORE INTO InstallRoot(path) VALUES(:path);
-- <eos>

-- name: upsert_install_watch!
-- # Parameters
-- param: command: i64
-- param: path: &str
-- param: digest: &str
-- param: generation: i64
INSERT OR REPLACE INTO InstallWatch SELECT :command,id,:digest,:generation FROM InstallRoot WHERE path=:path;
-- <eos>

-- name: delete_install_output!
-- # Parameters
-- param: command: i64
-- param: path: &str
DELETE FROM InstallOutput WHERE command=:command AND path=:path;
-- <eos>

-- name: delete_retired_install_output_edges!
-- # Parameters
-- param: path: &str
DELETE FROM NormalLink WHERE to_id IN (SELECT node FROM InstallOutput WHERE path=:path)
AND from_id IN (SELECT id FROM InstallCommand WHERE state='retired');
-- <eos>

-- name: delete_retired_install_outputs_at_path!
-- # Parameters
-- param: path: &str
DELETE FROM InstallOutput WHERE path=:path AND command IN (SELECT id FROM InstallCommand WHERE state='retired');
-- <eos>

-- name: mark_install_consumers_changed!
-- # Parameters
-- param: node: i64
WITH RECURSIVE consumers(id) AS (
    SELECT :node UNION SELECT to_id FROM NormalLink JOIN consumers ON id=from_id
) INSERT OR IGNORE INTO ChangeList(id,type,change)
SELECT id,type,0 FROM Node WHERE id IN consumers AND type=1 AND instr(flags,'i')>0;
-- <eos>

-- name: upsert_install_output!
-- # Parameters
-- param: command: i64
-- param: node: i64
-- param: path: &str
-- param: kind: &str
-- param: signature: &str
-- param: created: u8
-- param: generation: i64
INSERT INTO InstallOutput VALUES(:command,:node,:path,:kind,:signature,:created,:generation)
ON CONFLICT(command,path) DO UPDATE SET node=excluded.node,kind=excluded.kind,
signature=excluded.signature,generation=excluded.generation;
-- <eos>

-- name: complete_install_command!
-- # Parameters
-- param: id: i64
-- param: generation: i64
UPDATE InstallCommand SET state='clean',reason='',successful_fingerprint=fingerprint,generation=:generation WHERE id=:id;
-- <eos>

-- name: complete_install_attempt!
-- # Parameters
-- param: id: i64
UPDATE InstallAttempt SET state='complete',pending='' WHERE id=:id;
-- <eos>

-- name: delete_install_partials!
-- # Parameters
-- param: command: i64
DELETE FROM InstallPartial WHERE command=:command;
-- <eos>

-- name: for_each_retired_install_command&
SELECT c.id,t.dir,t.name FROM InstallCommand c JOIN InstallTask t ON t.id=c.task WHERE c.state='retired';
-- <eos>

-- name: can_remove_retired_install_output?
-- # Parameters
-- param: command: i64
-- param: node: i64
-- returns: bool
SELECT EXISTS(SELECT 1 FROM InstallOutput o JOIN Node n ON o.node=n.id
WHERE o.command=:command AND o.node=:node AND o.created AND n.srcid=:command AND n.type=4
AND NOT EXISTS(SELECT 1 FROM NormalLink WHERE to_id=:node AND from_id<>:command));
-- <eos>

-- name: delete_install_outputs!
-- # Parameters
-- param: command: i64
DELETE FROM InstallOutput WHERE command=:command;
-- <eos>

-- name: delete_retired_install_command!
-- # Parameters
-- param: id: i64
DELETE FROM InstallCommand WHERE id=:id;
-- <eos>

-- name: delete_install_graph_node!
-- # Parameters
-- param: id: i64
DELETE FROM Node WHERE id=:id AND type=10;
-- <eos>

-- name: cleanup_unused_install_records!
DELETE FROM InstallRoot WHERE id NOT IN (SELECT root FROM InstallWatch);
DELETE FROM InstallTask WHERE active=0 AND id NOT IN (SELECT task FROM InstallCommand);
DELETE FROM InstallEnv WHERE task NOT IN (SELECT id FROM InstallTask);
DELETE FROM InstallPredecessor WHERE task NOT IN (SELECT id FROM InstallTask);
DELETE FROM Node WHERE type=10 AND name LIKE '&install/%' AND id NOT IN (SELECT id FROM InstallTask UNION SELECT id FROM InstallCommand);
-- <eos>

-- name: delete_install_output_edge!
-- # Parameters
-- param: command: i64
-- param: node: i64
DELETE FROM NormalLink WHERE from_id=:command AND to_id=:node AND srcid IS NULL;
-- <eos>

-- name: preserve_install_path_node!
-- # Parameters
-- param: node: i64
-- param: command: i64
UPDATE Node SET type=0,srcid=NULL WHERE id=:node AND srcid=:command;
-- <eos>

-- name: delete_install_path_node!
-- # Parameters
-- param: node: i64
-- param: command: i64
DELETE FROM Node WHERE id=:node AND srcid=:command;
-- <eos>
