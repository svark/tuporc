# Progress Log

## 2026-02-23 — Fix: Output node not found while linking rule (UnbornList visibility bug)

**Commit:** `171edb9`
**Error observed:**
```
Error: Inserting link RuleToOutput(... ->./hwdesktop/hw/lib/win64/designspace.o)
       in tupfile ./hwdesktop/hm/designspace/Tupfile
Caused by:
   Output node id 42219 not found while linking rule
Location: tuporc\src\parse.rs:1005
```

### Root cause

The `LiveNode` SQL view is defined to exclude nodes that are in the `UnbornList` or `DeleteList`:

```sql
CREATE VIEW LiveNode AS
SELECT * FROM Node n
WHERE NOT EXISTS (
  SELECT 1 FROM ChangeList dl WHERE dl.id = n.id AND dl.change IN (1, 2)
);
-- change=1 → DeleteList,  change=2 → UnbornList
```

A `GenF` node (`designspace.o`, id=42219) was left in the **UnbornList** (`change=2`) from a prior
parse in which the owning rule never executed (interrupted build, earlier rule failure, etc.).
`mark_unborn` is called for every newly-inserted `GenF` node at parse time; the only code that
transitions a node out of UnbornList is `mark_rule_succeeded` → `mark_genfile_as_modified_inner`,
which only runs when the rule actually executes.

During the current incremental parse, `insert_node_in_dir` calls `fetch_upsert_node_raw`, which
looks up node 42219 via `fetch_node_by_dir_and_name_raw` (queries **`RawNode`** — all nodes).
It finds the node, so it goes down the update-existing path, calling `mark_modified(42219)`.

`add_to_modify_list` is:
```sql
INSERT INTO ChangeList(id, type, change) VALUES (:id, :rtype, 0)
ON CONFLICT(id) DO UPDATE SET change = 0
WHERE ChangeList.change <> 2;   -- ← intentionally protects UnbornList entries
```

Because `change=2`, the `WHERE` guard prevents the update. Node 42219 **stays in UnbornList**.
`mark_present` then adds it to `PresentList`, and its id (42219) is stored in `crossref`.

Later, `insert_link` (the `RuleToOutput` branch) retrieves id 42219 from `crossref` and calls:
```rust
tx.connection().fetch_node_by_id(output_id.0)
```
`fetch_node_by_id` queries **`LiveNode`**, which still excludes 42219 (still `change=2`).
It returns `None` → error.

### Fix (3 files)

**`tupdb/src/sql/queries.sql`** — added a raw-node variant of the by-id fetch:
```sql
-- name: fetch_node_by_id_raw_inner?
SELECT * FROM RawNode where id = :id LIMIT 1;
```

**`tupdb/src/queries.rs`** — added `fetch_node_by_id_raw` to the `LibSqlQueries` trait and
provided the implementation (mirrors `fetch_node_by_id`, calls `fetch_node_by_id_raw_inner`).

**`tuporc/src/parse.rs`** (the `RuleToOutput` branch of `insert_link`) — changed:
```rust
// before
.fetch_node_by_id(output_id.0)

// after
.fetch_node_by_id_raw(output_id.0)   // queries RawNode, visible even when Unborn/Deleted
```

Using `fetch_node_by_id_raw` (queries `RawNode`) is safe here because:
- The node was confirmed to exist in the `Node` table moments earlier by `insert_nodes_wrapper`.
- All that is needed from the fetch is the node's `RowType` (GenF vs DirGen) to complete the link.
- The ChangeList state of the node is irrelevant for the purpose of recording the producer link.
