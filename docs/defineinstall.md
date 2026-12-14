# `defineinstall` in Tuporc

**Implementation contract, version 1.** Tuporc schedules `defineinstall` tasks
alongside `install :` rules after the regular build. The Windows pilot used an
external runner. Its fixture counts below are acceptance targets for the native
implementation.

`tuporc install` builds the selected targets, learns what each install recipe
uses and produces, and reruns only affected commands on later installations.
`tuporc build` and bare `tuporc` stop after regular rule execution and
verification. They leave pending installs and task retirement cleanup for
the next `tuporc install`.

Tuporc treats the shell program as opaque. The converter supplies recipe text and
known ordering constraints. Neither component needs to recognize `cp`, parse
shell globs or infer a destination from command arguments.

## 1. Language and execution unit

```make
defineinstall install_optix
    @echo install optix
    -cp -rf $(OPTIX_LIB_DIR_INSTALLED)/libglad.so $(HW_BIN_DIR0)/
    -cp -rf $(OPTIX_LIB_DIR_INSTALLED)/libglfw.so.3 $(HW_BIN_DIR0)/
    -cp -rf $(OPTIX_LIB_DIR_INSTALLED)/libsutil_7_sdk.so $(HW_BIN_DIR0)/
endinstall

defineinstall install_resources
    bash install_resources.sh
endinstall

defineinstall install_cuda
    $(CP) -f $(CUDA_SOURCE_LIB) $(CUDA_DEST_LIB)
endinstall

defineinstall install_cudart : install_cuda
    $(CP) -f $(CUDA_DEST_LIB) $(HW_BIN_DIR0)/$(CUDA_SYMLINK)
endinstall
```

```text
block      = "defineinstall" WS name [ [ WS ] ":" [ WS ref { WS ref } ] ] EOL
             { recipe-line EOL } "endinstall" EOL
name       = [A-Za-z_][A-Za-z0-9_.-]*
ref        = name | relative-directory "::" name
WS         = one or more horizontal whitespace characters
EOL        = line ending or final end of file
```

- Use Tup's whitespace, comments, continuations and final-newline conventions.
  The terminator occupies its own line. Reject nesting, invalid names and
  duplicate active definitions in one owning Tupfile. An empty block is a
  valid ordering point.
- Resolve names in the owning Tupfile after including files and applying
  conditionals. A shared include creates a distinct instance per owning
  Tupfile. Resolve `../runtime::install_cuda` relative to the owner's directory.
  Reject unknown, ambiguous, outside-workspace or cyclic references before
  execution. The header lists install predecessors only.
- Apply normal Tup expansion including multiline macros, preserving the
  resulting logical recipe lines, quoting, shell escapes and source locations.
  Drop blank lines and full-line Tup comments. Do not split a line at pipes,
  semicolons or shell operators. A continued recipe is one command. Put a
  stateful multiline program in one script or one continued command.
- Each logical command runs in its own shell from the owning Tupfile's
  directory with the configured shell and exported environment. The shell
  must support the recipe's dialect. Use an explicit compatible interpreter
  where necessary. Preserve the child exit code.
- Strip leading recipe modifiers after expansion. `@` suppresses normal
  command echo. `-` permits continuation after a nonzero shell exit, emits a
  warning and leaves that command dirty. It cannot suppress trace, ownership
  or verification errors. Reject an unsupported Make `+` modifier.
- Process commands in source order, skipping clean commands. A script, loop,
  pipeline or recursive copy is one scheduling unit including all descendants.
  A command must wait for its writers. Detached writers are unsupported.
  No shell state carries across commands.
- Source order constrains commands that run together. It does not force a
  clean line to run when another line changes. If two operations must always
  run together, such as removing an old alias and replacing it, keep them
  in a single shell invocation. A converter must preserve such a script as
  one unit when independent line execution cannot be established.

For example, a full `tuporc install` runs the OptiX block automatically. After a
successful discovery, changing only `libglad.so` runs its copy alone. The
status line also has its own identity. A script invoked on one line is
always retried as a whole.

Keep `definetask` and `install :` semantics intact. A converter must choose one
automatic owner for a recipe. Never emit an active static copy and a discovered
copy for the same destination.

### Declared copy commands

A recipe line beginning with `tup-install-copy ` uses the same install
scheduler and manifest as shell commands. The rest of the line is a JSON
array. The kind is `file`, `tree` or `glob`, followed by the source
and destination expressed as workspace-relative paths. A glob uses the same
filename pattern in both paths and may list excluded basenames after the
destination.

```text
defineinstall install_runtime
    tup-install-copy ["file", "packages/runtime.dll", "bin/runtime.dll"]
endinstall
defineinstall install_resources
    tup-install-copy ["tree", "packages/data", "share/data"]
endinstall
```

A declared copy checks every destination against the live producer index
before writing. It adopts existing byte-identical files in place. If an
unowned file at a declared destination differs, Tuporc first saves its
original bytes beneath `.tup/install-adoption`, retaining the destination
path in the backup name, and then replaces the file. Tuporc preserves
previously unowned destinations on retirement. Files created by the task
are eligible for the ordinary retirement checks.

Declared copy inputs can cross a top-level workspace directory symlink or
junction. The manifest retains the logical workspace path for regular
producer links, source signatures and recursive membership. The installer
does not descend nested link entries in a watched tree. Destinations
remain subject to the link checks for writes, backup and retirement. These
copies supply their observations directly from the declared mapping. The
shell trace policy below applies to ordinary recipe lines.

## 2. Identity and durable state

Identify a task by its owning Tupfile and name. Give each command a persistent
ID independent of its line number, command text, PID and current process
generation. On successful reparse, match unchanged expanded commands within
the task by fingerprint, pairing identical occurrences in source order. Match
remaining edits one-to-one in order between unchanged neighbors. If the match
is ambiguous, retire the unmatched old instances and discover the new ones.
Changes to order or predecessor bindings invalidate affected commands even
when their text matches. Inserting a comment must not rerun unrelated copies.

The fingerprint covers expanded command bytes, modifiers, working directory,
shell executable and options, relevant exported environment values and the
trace contract version. Use length-delimited fields and a stable hash.
Never log raw environment values. Track external script contents as ordinary
observed file inputs, even if the command text is unchanged.

Persist the following logical records in the build database. Physical table
names are suggestions. The temporary I/O database is cleared between phases.

| Record | Required data |
|---|---|
| `InstallTask` | Task ID, owning Tupfile, name, source location, predecessor IDs, last successful parse generation |
| `InstallCommand` | Command ID, task ID, ordinal, executable recipe reference, current and last successful fingerprints, state, dirty reason, last successful execution generation |
| `InstallInput` | Command ID, input node ID, access kind, execution generation, last verified file signature |
| `InstallWatch` | Command ID, shared recursive glob ID, last accepted membership digest, execution generation |
| `InstallOutput` | Command ID, output node ID and normalized path, kind, last verified content hash or directory presence, creation provenance, execution generation |
| `InstallAttempt` | Command ID, attempt ID, start state, completion or interruption, failure reason and pending cleanup |

Project learned file edges into the existing graph as `input â†’ command` and
`command â†’ GenF`. Maintain one producer per path across all phases. Preserve
ordinary `File` and generated `GenF` input types and producer IDs. Use a
distinct command identity in the graph since `Node(dir, name)` is unique and
two tasks can contain identical text. Use a schema migration with empty install
state for existing workspaces.

**Parse generation answers whether a definition exists. Execution generation
answers what a command learned on its last successful run.** Parsing must
never expire learned dependencies merely because a clean command did not run.
Keep runtime ownership distinct from parse-owned links. When multiple reasons
support one `NormalLink`, remove it only when its last reason disappears.

## 3. Required behavior of `tuporc install`

```text
parse and reconcile definitions in the successfully parsed scope
select regular rules and install tasks, including known producers and predecessors
validate the combined dependency graph
run selected regular rules and drain and verify their I/O
if the build or verification failed, skip all installation and cleanup
refresh affected install inputs, outputs and directory memberships
recompute the selected install work, including previously clean commands
for each ready install unit in dependency order:
    recheck changes published by its predecessors
    if dirty, execute, drain, verify and publish its new observations
    propagate changed outputs and changed memberships to later consumers
reconcile eligible retired outputs after successful installation
```

1. A full installation selects all active install tasks. A directory install selects
   tasks owned in that subtree plus their transitive predecessors. A previously
   learned output target selects its owner. Unrelated unselected tasks retain
   pending work. Do not retire a task because a target filter excluded it.
2. Include known regular producers of learned inputs in selection before
   building. For known recursive roots, also consider newly declared regular
   outputs beneath those roots. A regular rule depending on an install
   product is an error. Detect cycles through file links as well as headers.
3. A first full build needs no installed artifacts. An undiscovered command in
   a targeted build cannot identify an unselected producer hidden in a script.
   If required inputs are unavailable, report the failure and recommend running
   `tuporc install` without targets or including the producer. Never invent a
   source node for an absent generated file. A never-observed output path
   cannot by itself select an unknown task.
4. The install check must run even if the initial runnable-rule list was empty.
   A failed regular phase blocks installation even with `-k`. Parsing alone,
   including `tuporc parse`, must never execute these recipes or delete their
   installed files.
5. Schedule static `install :` rules and discovered commands in one install
   dependency order. A named predecessor must finish cleanly before its
   dependents start. A predecessor that ran invalidates its named dependents
   once for this installation. A clean predecessor alone does not. Learned file
   edges invalidate only consumers whose inputs changed.
6. Serialize first discovery and commands with unknown write sets in version 1.
   Use normalized owner path, task name and ordinal as deterministic tie
   breakers. Correctness must never depend on this order. Require an explicit
   header dependency for a first-run install chain. If a later writer invalidates
   an already executed reader, report the missing ordering edge, leave the
   reader dirty and fail the installation. Do not silently discard install cycles.
7. A hard failure stops that task and blocks its dependents. With `-k`,
   independent tasks may continue. An ignored shell failure allows subsequent
   lines to run, leaves the task incomplete and blocks named dependents.
   Report incomplete tasks separately. An ignored failure alone is a warning,
   but a required blocked dependent makes the installation unsuccessful.

## 4. Trace classification and recursive watches

Start tracing before launching the shell. Associate every child with the
command using the root PID **and process generation**. Drain the entire process
tree and check trace completeness before verification. Normalize paths with
Tuporc's workspace and platform rules. Exclude Tuporc's own metadata and
trace files. Track only workspace paths eligible for scanning. Diagnose
ignored or external dependencies when observable. Never claim or delete
external files.

| Observation | Required action |
|---|---|
| Successful read or file mapping | Link the existing input node, including scripts, sourced helpers and generated files. Resolve missing database entries against the scan and producer index first. |
| Open or metadata probe | Never infer a write or ownership from an open. Retain a conservative input dependency for a probed existing source when appropriate. |
| Write, create or overwrite | Consider the final surviving regular file an output candidate, including zero-length files. Verify its final path and hash. |
| Read and write of the same path | Classify the final output first. Exclude its self-edge. Reject in-place changes to a known source or another producer's file. |
| Delete, transient file or rename | Drop temporary files gone at completion. Require evidence for a final rename destination. A delete alone never grants ownership. |
| Directory enumeration | Record a recursive membership watch on a source directory, including an empty directory. A directory open alone is insufficient. |

Classify directory events after collecting writes. Exclude destination-only
enumerations and internal staging directories. If a source root overlaps the
command's output tree and cannot be separated safely, report ambiguity and
require an explicit rule. Do not guess a source root from a common prefix of
file reads. A backend missing enumeration coverage must report that limitation
and conservatively rerun uncertain commands on each selected installation.

For each command, collapse nested source directories to the outermost
**observed** roots. Share one recursive watch per normalized root and scan
policy across commands. A watch persists through an empty or missing root.
Watch the nearest existing ancestor for recreation.

- Hash a deterministic sorted sequence of length-delimited relative paths and
  node kinds, including `File`, `GenF`, `Dir` and `DirGen`. Distinguish missing
  from empty. Include empty subdirectories and follow workspace ignore and
  link traversal policy. Never follow a directory cycle or escape the workspace.
- Retain individual input edges for content changes. Membership alone cannot
  detect an edit to an existing file. A single changed member reruns the
  whole command once.
- Invalidate candidate roots from directory changes, additions, removals,
  renames, type changes and materialized producer outputs. Include changes
  reported after the initial scan. Refresh after the regular phase and before
  downstream install commands. A new descendant need not have been observed
  previously. Check its watched ancestors.
- Recompute each affected shared digest once per change batch. Compare it
  with each consumer's **last successful** digest. Updating the shared cache
  cannot acknowledge work for a skipped or failed consumer. With no reliable
  change feed, rescan the watched roots before deciding a command is clean.
- A changed watch directly dirties the install command. A Tupfile reparse
  alone cannot schedule a shell command whose text stayed unchanged.

## 5. Dirty checks and publication

Run a selected command if it has no successful record, its fingerprint or
ordering changed, its last attempt failed or was interrupted, an input changed
or disappeared, a watch changed, or an owned output is missing, has changed
type or differs from its recorded hash. Track clean commands independently
within a task. A change to one OptiX library must not schedule the other two
copies. A clean installation launches no install shells.

| State | Next action |
|---|---|
| `new` or `dirty` | Wait for producers and predecessors, then persist `running` before spawning. |
| `running` | Stage observations. Publish only after the checks below. Recover a leftover attempt as dirty on restart. |
| `clean` | Retain the last successful record until an invalidation or retirement. |
| `failed` or `uncertain` | Keep the last successful record, explain the cause and retry on the next selected installation. |
| `retired` | Stop scheduling. Preserve ownership metadata until cleanup or transfer is resolved. |

A command may publish only after successful exit, complete tracing, stable
inputs, validated output ownership and verification of the resulting files.
Use one database transaction per command. Allocate a new execution generation,
publish inputs, watches, outputs, hashes and graph edges together, then mark
clean. After a complete run that replaces a command's inputs, remove stale
learned reads and watches. Keep prior evidence for outputs verified by
presence alone.
Bind watches to the membership used by this run. If inputs or membership
change during execution, leave the command dirty for retry.

For directory setup commands such as `mkdir -p`, record a proven directory
creation as a presence requirement. Multiple commands can require the same
directory. If it disappears, schedule setup before the copies. Recreate missing
parent directories of already owned file outputs before running their owners,
as for ordinary rules. A directory requirement never grants ownership of its
contents. If the backend cannot establish directory creation, keep setup and
the dependent operation together in the original script.

Apply the following rules to uncertain output sets.

- A fully traced successful status-only command with no relevant workspace
  filesystem activity can be clean with no outputs. This requires a matched
  process start, completion and a complete trace. An empty enumerated
  source can be clean with a live watch. Neither case clears prior ownership.
- A copy can skip existing files, for example with `cp -u`. Retain previously
  verified outputs whose hashes still match, and the dependencies needed to
  refresh them. A first run that merely probes a possible destination cannot
  claim it. Record unresolved file activity without proven outputs as
  `uncertain` and warn. Do not silently count it as a verified installation.
- If a dirty owned output is still missing or externally changed and the
  command neither repaired it nor proved its removal, fail verification.
  A zero exit code alone cannot acknowledge a stale destination.
- The old manifest minus this run's writes is **not** a deletion list. For
  an edited recipe or a shrinking tree, release an old output only on proven
  intentional removal, explicit ownership transfer, or retirement. A traced
  successful deletion of an owned path that stays absent is sufficient.
  Preserve and report ambiguous leftovers. Plain recursive `cp` does not
  promise mirror deletion. Use a declared tree mapping for exact pruning.

A failed shell, missing trace coverage, ownership conflict, cancellation or
database failure must never replace the last successful manifest with a
partial one. Persist the retry reason, including paths with possible partial
writes. Do not treat failed attempt files as new source inputs on the next
scan. A database rollback cannot restore filesystem changes. Report partial
side effects explicitly. A backend unable to trace any file operations must
fail discovery with an actionable diagnostic.

## 6. Ownership and retirement

Use the pre-execution scan and producer index to distinguish newly created
files, a command's existing products, ordinary workspace files and outputs of
other producers. Check known conflicts before launch and recheck all observed
writes before publication. Two commands cannot own the same file. Report the
path, both task locations and the attempt that wrote it. Never silently
convert a known source or another producer's output to this command's `GenF`.

Treat a pre-existing, unowned destination as unproven. Automatic deletion
requires evidence that the command created the file or an explicit ownership
handoff from an existing producer. For a populated installation without that
evidence, report the path and require a declared mapping or a clean staging
root. Tracing detects unknown writes after they happen. It provides no
filesystem isolation. Use isolated staging for untrusted or destructive recipes.

On a successful parse, retire missing commands and tasks only within the
reconciled scope. This includes a confirmed deleted owning Tupfile or a
definition removed by an active conditional. A failed parse, incomplete
discovery, omitted target or skipped execution is never evidence of retirement.

1. Save the previous manifest and queue retirement before generic orphan
   cleanup can cascade away the command, its links or its outputs.
2. After a successful build and install in the affected scope, check for new
   owners first. A renamed or replaced task may take over a retired path
   only after verification. Never delete a reassigned path.
3. For an unclaimed output, revalidate its canonical parent, file type and
   recorded hash immediately before cleanup. Delete only a proven, exclusively
   owned, unchanged file inside the workspace. Already missing is success.
   Preserve and report externally changed files, links and unproven paths.
   Never recursively remove an installation directory.
4. Release obsolete edges, ownership and unreferenced watches. Keep shared
   watches while any consumer remains. Keep failed cleanup pending for an
   idempotent retry. A preserved external file must cease to be a managed
   output once retirement is resolved.

## 7. Implementation map

| Component | Change |
|---|---|
| [tuprs parser](../tuprs/lib/parser.rs) and [expansion](../tuprs/lib/transform.rs) | Parse a distinct install block beside `parse_task_statement`. Preserve command boundaries, source locations and predecessor references. Do not expand a recipe into a list of copied files. |
| [Graph insertion and retirement](../tuporc/src/parse.rs) | Reconcile command IDs and parse generations. Protect dynamic products from `mark_unlinked_outputs`, `mark_retired_rules` and `clean_deleted_nodes` until retirement is resolved. |
| [Database schema](../tupdb/src/sql/node_table.sql) and [observed links](../tupdb/src/db.rs) | Add durable records and transactions. Keep `DynIO` as per-attempt evidence. Retain links by origin when the same pair has declared and learned reasons. |
| [Glob queries](../tupdb/src/queries.rs) and [invalidation](../tupdb/src/sql/inserts.sql) | Reuse indexed directory traversal. Existing `hash_glob_matches` selects files only and the glob invalidation query targets Tupfiles. Add a recursive membership mode and command consumers without changing ordinary glob semantics. |
| [Scheduler and verifier](../tuporc/src/execute.rs) | Revisit the early empty-work returns and `execute_rule_phases`. Drain build I/O before refreshing watches. Give discovered commands a dedicated verification path in `verify_node_io`. Regular rules still reject undeclared writes. Ordinary tasks retain their current behavior. |
| [Trace event model](../tupetw/src/lib.rs), [Windows collector](../tupetw/src/windows.rs) and [helper protocol](../tuporc/src/elevation.rs) | Consume `DirectoryEnumeration` with process generations. Surface lost events and unsupported capabilities. Verify that final rename and overwrite evidence is available before claiming outputs. |

Expose a diagnostic for every run, skip, failed discovery, conflict and
retirement. Include task, command location, reason and affected path where
applicable. A verbose summary should count commands run, watches refreshed,
files claimed, preserved and removed. Do not print suppressed command text
or secrets.

### Suggested implementation sequence

1. Parse blocks, test expansion, and persist identities and predecessors.
   Gate execution until tracing and publication are available.
2. Implement serialized discovery, file ownership checks and transactional
   publication. Verify clean restarts and one-command reruns using OptiX.
3. Add the post-build refresh, recursive watches and install ordering.
   Exercise a generated Kitware member and the CUDA alias on a fresh database.
4. Implement retry, retirement and ownership transfer. Run the lifecycle
   tests before enabling automatic conversion. Keep unsupported recipes in
   the migration report until they have a verified execution path.

## 8. Acceptance tests

Use temporary roots and independent process invocations against the same
database. Assert executed command IDs, contents, ownership and persisted edges.
Run deterministic trace replay tests on all platforms and live tracing tests
on supported backends.

| Scenario | Required result |
|---|---|
| Parse examples, macros and continuations | Three independent OptiX copies plus one status command. A pipeline or continued command gets one ID. Duplicate names and cycles fail before execution. |
| Build only | `tuporc build` and bare `tuporc` skip static copies, tracked tasks and task retirement cleanup. The next `tuporc install` picks up pending work. |
| Cold full installation with mixed sources | A regular rule creates a missing `GenF` beside a `File`. Both install in that invocation. The original producer remains intact. |
| Unchanged installation and unrelated reparse | Zero install commands run. Learned edges, hashes and execution generations survive a restart. |
| Regular failure with `-k` | No install command or pending cleanup runs, even when another regular rule succeeded. |
| Single input or external script edited | Only the affected command and required consumers rerun. Editing the inline command changes its fingerprint. Adding a comment does not. |
| Deleted or externally modified destination | The owner alone repairs it. A failed repair leaves it dirty. The following successful unchanged installation is idle. |
| Shared destination directory removed | Restore the directory before its copies. Deleting one task must never remove another task's installed files. |
| Newly added subtree | Add an empty directory, then a nested file and a newly generated sibling in separate installations. Each membership change triggers one copy. A content-only change uses the file edge. |
| Shared watch, partial selection | Two tasks observe one root. Updating one must leave the other invalidated until it runs successfully. |
| CUDA alias chain | A targeted first installation of the alias selects its predecessor. Verify that the versioned file exists before the alias command starts. |
| No-op and update-only copies | A skipped write preserves ownership and dependencies. An unexplained missing output cannot become clean. No unrelated file is adopted. |
| Trace loss, failed command or interrupted commit | Preserve the prior successful generation and retry. Exercise PID reuse, child processes, empty roots and delayed writes. |
| Task edit, disappearance and reassignment | Remove one command, then its task, then an owning Tupfile. Clean up only eligible files. Preserve externally edited files and new owners. Failed or partial parses cannot retire work outside their scope. |
| Two writers or phase inversion | Reject competing owners and regular consumers of installed outputs. Never weaken normal rule verification. |
| Source file removed from a copied tree | Rerun the copy. Preserve any unproven leftover and report it. An explicitly deleted owned path can be released. |

The Windows pilot used 106 commands from `hm/exec` and six from
`hwcommon/asml/codebase`. It verified 2,771 staged file outputs and 14 watched
roots using stand-in contents. One tree needed a native copy because Cygwin
`cp` confused extensionless destinations with their `.exe` siblings. These
counts describe that fixture only. Native acceptance must reproduce the
behavior using `defineinstall` directly, without the pilot's receipts, temporary
JSON manifest, hand-supplied output inventory or external invalidation loop.
