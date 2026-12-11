--- A table that tracks the dynamic IO based dependencies and dependents of a rule
---  typ: 0 - dependencies read by a rule, 1 - dependents written by a rule
DROP TABLE IF EXISTS DYNIO;
DROP TABLE IF EXISTS DynIOPath;
CREATE TABLE DynIOPath (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE
);
CREATE TABLE DYNIO
(
    path_id  INTEGER       not NULL,
    pid      INTEGER       not NULL, --- process id of the rule that created this entry
    gen      INTEGER       not NULL, --- generation number of the process that created this entry. This is used to detect stale entries
    typ      INTEGER       not NULL, --- 0 - dependencies read by a rule, 1 - dependents written by a rule
    childcnt INTEGER       not NULL  --- number of children and self of the process that created this entry
);
CREATE INDEX DYNIOIDX ON DYNIO (pid);
