-- name: for_each_install_graph_node&
SELECT id FROM LiveNode WHERE type IN (1,10) AND instr(flags,'i')>0;
-- <eos>

-- name: has_retired_install_work?
-- # Parameters
-- returns: bool
SELECT EXISTS(SELECT 1 FROM InstallCommand WHERE state='retired') OR EXISTS(SELECT 1 FROM InstallTask WHERE NOT active);
-- <eos>

-- name: for_each_active_install_task&
SELECT id,dir,name,source FROM InstallTask WHERE active ORDER BY dir,name;
-- <eos>

-- name: for_each_bound_install_predecessor&
-- # Parameters
-- param: task: i64
SELECT predecessor FROM InstallPredecessor WHERE task=:task;
-- <eos>

-- name: for_each_install_env_key&
-- # Parameters
-- param: task: i64
SELECT key FROM InstallEnv WHERE task=:task;
-- <eos>

-- name: for_each_planned_install_command&
-- # Parameters
-- param: task: i64
SELECT id,ordinal,line,script,quiet,ignore_error FROM InstallCommand
WHERE task=:task AND state!='retired' ORDER BY ordinal;
-- <eos>

-- name: for_each_static_install_rule&
SELECT id FROM LiveNode WHERE type=1 AND instr(flags,'i')>0;
-- <eos>

-- name: for_each_generated_product&
SELECT n.srcid,d.name||'/'||n.name FROM Node n JOIN DirPathBuf d ON n.dir=d.id
WHERE n.type=4 AND n.srcid IS NOT NULL;
-- <eos>

-- name: for_each_install_consumed_path&
SELECT w.command,r.path FROM InstallWatch w JOIN InstallRoot r ON r.id=w.root
UNION SELECT command,path FROM InstallInput;
-- <eos>

-- name: for_each_regular_build_rule&
SELECT id FROM LiveNode WHERE type=1 AND instr(coalesce(flags,''),'i')=0;
-- <eos>

-- name: is_install_rule_modified?
-- # Parameters
-- param: id: i64
-- returns: bool
SELECT EXISTS(SELECT 1 FROM ModifyList WHERE id=:id);
-- <eos>

-- name: mark_install_command_dirty!
-- # Parameters
-- param: id: i64
-- param: reason: &str
UPDATE InstallCommand SET state='dirty',reason=:reason WHERE id=:id;
-- <eos>
