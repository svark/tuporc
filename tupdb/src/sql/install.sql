-- Task and command IDs are graph nodes, independent of source positions and script text.
-- Their lifetime (including pending retirement) is longer than a parse generation.
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS InstallTask (
    id INTEGER PRIMARY KEY, owner_id INTEGER NOT NULL, owner TEXT NOT NULL,
    dir TEXT NOT NULL, name TEXT NOT NULL, source TEXT NOT NULL, line INTEGER NOT NULL,
    generation INTEGER NOT NULL, active INTEGER NOT NULL, UNIQUE(owner, name)
);
CREATE TABLE IF NOT EXISTS InstallPredecessor (
    task INTEGER NOT NULL, dir TEXT NOT NULL, name TEXT NOT NULL,
    predecessor INTEGER, PRIMARY KEY(task, dir, name)
);
CREATE TABLE IF NOT EXISTS InstallEnv (
    task INTEGER NOT NULL, key TEXT NOT NULL, PRIMARY KEY(task, key)
);
CREATE TABLE IF NOT EXISTS InstallCommand (
    id INTEGER PRIMARY KEY, task INTEGER NOT NULL, ordinal INTEGER NOT NULL, line INTEGER NOT NULL,
    script TEXT NOT NULL, quiet INTEGER NOT NULL, ignore_error INTEGER NOT NULL,
    fingerprint TEXT NOT NULL, successful_fingerprint TEXT, generation INTEGER,
    state TEXT NOT NULL DEFAULT 'new', reason TEXT NOT NULL DEFAULT 'first discovery'
);
CREATE INDEX IF NOT EXISTS InstallCommandTask ON InstallCommand(task,ordinal);
CREATE TABLE IF NOT EXISTS InstallInput (
    command INTEGER NOT NULL, node INTEGER NOT NULL, path TEXT NOT NULL, kind INTEGER NOT NULL,
    signature TEXT NOT NULL, generation INTEGER NOT NULL, PRIMARY KEY(command,path)
);
CREATE TABLE IF NOT EXISTS InstallRoot (
    id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS InstallWatch (
    command INTEGER NOT NULL, root INTEGER NOT NULL, digest TEXT NOT NULL,
    generation INTEGER NOT NULL, PRIMARY KEY(command,root)
);
CREATE TABLE IF NOT EXISTS InstallOutput (
    command INTEGER NOT NULL, node INTEGER NOT NULL, path TEXT NOT NULL,
    kind TEXT NOT NULL, signature TEXT NOT NULL, created INTEGER NOT NULL,
    generation INTEGER NOT NULL, PRIMARY KEY(command,path)
);
CREATE UNIQUE INDEX IF NOT EXISTS InstallFileOwner ON InstallOutput(path) WHERE kind='file';
CREATE TABLE IF NOT EXISTS InstallAttempt (
    id INTEGER PRIMARY KEY AUTOINCREMENT, command INTEGER NOT NULL,
    state TEXT NOT NULL, reason TEXT NOT NULL, pending TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS InstallPartial (
    command INTEGER NOT NULL, path TEXT NOT NULL, signature TEXT NOT NULL,
    PRIMARY KEY(command,path)
);
COMMIT;
