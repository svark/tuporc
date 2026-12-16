-- Reset once per build, in the same transaction as the run status.
-- Keep the measurements even if a later parse retires the corresponding node.
-- name: create_build_timing_tables!
CREATE TABLE IF NOT EXISTS BuildInfo (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    num_jobs INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS RuleTiming (
    rule_id INTEGER NOT NULL,
    elapsed_us INTEGER NOT NULL
);
-- <eos>

-- name: clear_rule_timings!
DELETE FROM RuleTiming;
-- <eos>

-- name: set_build_job_count!
-- # Parameters
-- param: num_jobs : i64
INSERT OR REPLACE INTO BuildInfo (id, num_jobs) VALUES (1, :num_jobs);
-- <eos>

-- name: insert_rule_timing!
-- # Parameters
-- param: rule_id : i64
-- param: elapsed_us : i64
INSERT INTO RuleTiming (rule_id, elapsed_us) VALUES (:rule_id, :elapsed_us);
-- <eos>

-- name: mean_rule_timing?
-- # Parameters
-- returns: Option<i64>
SELECT CAST(AVG(elapsed_us) AS INTEGER) FROM RuleTiming WHERE elapsed_us > 0;
-- <eos>
