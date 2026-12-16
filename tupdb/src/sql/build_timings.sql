-- Reset once per build, in the same transaction as the run status.
-- Keep the measurements even if a later parse retires the corresponding node.
CREATE TABLE IF NOT EXISTS BuildInfo (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    num_jobs INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS RuleTiming (
    rule_id INTEGER NOT NULL,
    elapsed_us INTEGER NOT NULL
);
DELETE FROM RuleTiming;
