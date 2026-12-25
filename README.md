# tuporc

Tuporc orchestrates the execution of multiple compilation steps inferred from latest source code changes.
It follows Mozilla tup build idea to track file changes and dependencies both statically and dynamically thereby
minimize unnecessary recompilation by tracking dependencies and only rebuilding what is necessary.

## Building and installing

Run `tuporc build` to scan, parse and execute regular rules. Bare `tuporc`
builds the current directory. Run `tuporc install` to build and verify the
selected targets first, then run pending install steps. Both commands accept
the same directory targets and build options.

During a build, Tuporc shows one progress indicator and prints each completed
rule and its output above it. Failed rules include the working directory,
command, and failure reason. Redirected output includes the same details.

### Choosing the default job count

Builds and installs default to the smaller of the available logical CPU count
and the number of 3.5 GiB jobs that fit in usable RAM. Tuporc reserves 2 GiB
for the system and other processes and uses Linux cgroup limits when present.
The default allows at least one job. Pass `-j` to set the global job count.
If Tuporc cannot determine available RAM, it uses the CPU count.

### Limiting concurrency for a Tupfile

Set `TUP_MAX_PARALLEL := 4` in a Tupfile to allow at most four jobs from
that Tupfile at once, including rules from its includes and Lua scripts.
The global `-j` limit and any per-rule limits still apply. Other Tupfiles
can use the remaining global slots.

Set `TUP_JOB_MEMORY_MIB := 6144` for a memory-based limit. Tuporc divides the
current machine's usable RAM by the estimate and allows at least one job.
When both Tupfile settings are present, the smaller limit applies.

### Limiting concurrency for a rule

Put `.MAXPARALLEL n` immediately above a rule, with `n` a positive integer.

```make
.MAXPARALLEL 2
: foreach *.cc |> c++ -c %f -o %o |> %B.o
```

Tuporc runs at most two jobs from that declaration at a time. Other ready
rules can fill the remaining slots under the global `-j` limit. Each annotated
declaration has its own limit. The limit counts jobs started by Tuporc.

For Lua rules, set `max_parallel` in the output table. Repeated calls from
the same line in one Tupfile's Lua evaluation share the limit.

### Environment values in Tupfiles

Use `import NAME` to make an environment value available to `$(NAME)`.
`import NAME=default` supplies a fallback if the variable is absent.

Use `export` to pass Tupfile values to build and install commands.

```make
export MODE := release
export FLAGS = $(BASE_FLAGS)
export FLAGS += -Wall
export CC CXX
unexport DEBUG
```

An export assignment uses the usual Tupfile operators (`=`, `:=`, `+=`, `?=`).
You can also export a list of names, including `export $(NAMES)`. A bare
`export` selects all variables with alphanumeric or underscore names.
A bare `unexport` cancels that default. Explicit choices still apply.

Build and install commands inherit the launcher's environment with the
owning Tupfile's final exports applied, including changes from includes.
`export NAME` uses the Tupfile value, then the launcher value, then an
empty string. It doesn't import the launcher value for `$(NAME)`.
`unexport NAME` removes the name from child environments.

Tup's `$(shell-io ...)`, `$(shell-noio ...)`, and `run` start with a small
process environment for locating and starting tools. They also receive
imports and exports in scope at that point. Lua's own process and environment
APIs use the environment supplied to Tuporc by its launcher.

Changes to recorded parse-time environment values cause the affected
Tupfiles to be parsed again. Changing exports also schedules the owning
Tupfile's rules even when the command text is unchanged. Tuporc stores
expanded Tupfile overrides in the local build database. For launcher values
passed through unchanged, it stores fingerprints.

### Dependencies within a phase

When one rule reads another rule's output in the same phase, the Tupfile must
establish their execution order. A primary input, an order-only input after
`|`, or a group dependency can establish that order, including through
intermediate rules.

A **group** is a named collection of outputs from one or more rules. Here,
the first rule adds `generated.h` to `<headers>`. The second lists `<headers>`
after `|` so compilation waits for all headers in the group without adding
them to `%f`.

```make
: schema.txt |> generate %f > %o |> generated.h <headers>
: main.c | <headers> |> cc -c %f -o %o |> main.o
```

Tuporc reports a missing dependency if only a previous trace connects the
rules. This check includes writes to excluded paths.
If the producer has a group that the reader can depend on without creating a
cycle, the error suggests its path relative to the reader's Tupfile. In the
example above, omitting `| <headers>` would prompt you to add `<headers>` after `|`.

If a rule writes an undeclared file that other rules may have read out of
order, Tuporc keeps the writer, those readers, and their downstream dependents
pending for the next build that selects them. Fix the dependency in the
Tupfile before rebuilding.

### Why installation waits for the build

`tuporc install` waits for all selected build rules to finish and pass file
I/O verification before starting any `install :` rule or `defineinstall` task.
If the build fails, Tuporc skips installation even with `-k`.

This lets an install script read existing workspace files and outputs from
the completed build, including excluded files and Windows `.pdb` files,
without listing each one just to establish execution order. The cost is less
parallelism. Even if `app.exe` is ready to copy, the copy waits for unrelated
build rules in the same selection to finish.

Install steps can use build outputs, but build rules cannot depend on install
outputs. For example, if compiling `main.c` requires a copy of `config.h` in
`include/`, an install step would copy it too late. Use a regular build rule
to copy the header and list `include/config.h` as an input to the compile rule.

### MSVC debug builds with `/Zi`

With [`/Zi`][msvc-debug], MSVC stores debug information in a compiler PDB.
Several compiler processes can share that file. With [`/FS`][msvc-fs],
the long-running `MSPDBSRV.EXE` process writes it on their behalf. A trace
can then attribute a write to the rule that started the server even when
another rule requested the write.

To avoid false dependency errors, Tuporc ignores traced `.pdb` reads and
writes during Windows build verification. **This also hides real missing
dependencies on PDBs**, including those produced by the linker. If a build
rule needs a PDB, declare the dependency in the Tupfile. Tuporc still honors
explicit dependencies. Install steps can copy PDBs like any other file, and
dependencies between install steps are still checked.

An alternative is `/Z7`. It embeds debug information in each `.obj`, avoiding
the shared compiler PDB at the cost of larger object files and static
libraries. The linker can still produce a final PDB with `/DEBUG`.

[msvc-debug]: https://learn.microsoft.com/en-us/cpp/build/reference/z7-zi-zi-debug-information-format?view=msvc-170
[msvc-fs]: https://learn.microsoft.com/en-us/cpp/build/reference/fs-force-synchronous-pdb-writes?view=msvc-170

### Inspecting the last build's timings

Tuporc records timings in the SQLite database `.tup/db` automatically.
`BuildInfo.num_jobs` holds the parallel job limit (`-j` or its default).
`RuleTiming` records elapsed wall time in microseconds for each command
that ran, including failed commands and install copies. Skipped rules have
no entry. Parallel commands can overlap, so adding their times can exceed
the total build time.

Run these queries against `.tup/db` to see the job limit and the ten slowest
commands.

```sql
SELECT num_jobs FROM BuildInfo;

SELECT t.rule_id, t.elapsed_us / 1000000.0 AS seconds,
       coalesce(c.script, n.name) AS command
FROM RuleTiming AS t
LEFT JOIN Node AS n ON n.id = t.rule_id
LEFT JOIN InstallCommand AS c ON c.id = t.rule_id
ORDER BY t.elapsed_us DESC
LIMIT 10;
```

The next `tuporc build` or `tuporc install` resets the tables once at startup,
even if there is no work. Both phases of `tuporc install` share one set of
timings. Running `tuporc parse` preserves the measurements.

## Running a named task

Use `tuporc build '&task{greet}'` to run a regular `definetask`. Quote the
target so the shell passes the ampersand and braces through to Tuporc.

```make
definetask prepare:
  echo preparing
endtask

definetask greet: &task{prepare}
  echo hello
endtask
```

Run from the directory containing the Tupfile or specify a directory, for
example `tuporc build 'app/&task{greet}'`. To select several tasks, pass each
as a separate target. Tuporc builds required files first, then runs prerequisite
tasks before their dependents. Each task runs once per invocation, even when
all build rules are up to date. Each recipe line runs in a separate shell in
the owning Tupfile's directory.

Directory builds skip these tasks. Their writes are untracked. Use a regular
rule for generated build outputs or `defineinstall` for tracked installation.

## Previewing a task recipe

Run `tuporc print-task greet` to print the shell recipe for a named task in
the current directory's `Tupfile`. For example, this prints `echo hello`.

```make
MESSAGE := hello
definetask greet:
  echo $(MESSAGE)
endtask
```

Use `tuporc print-task -f app/Tupfile check package` to print multiple
recipes in the order given. For each name, active definitions from the Tupfile
and its includes are printed in parse order. Request prerequisite tasks by name
to see their recipes too. The command needs no build database and runs no tasks
or build rules.
Recipe variables are expanded after the Tupfile and its includes have been read.
Assignments using `:=` and conditionals are evaluated in source order.
Normal parse-time expressions such as `$(shell ...)` are still evaluated.

## Installing after a successful build

Prefix a rule with `install` to run it in the [install phase](#why-installation-waits-for-the-build).

```make
EXEC := app.exe
CP := cp
INSTALL_DIR := bin

install : $(EXEC) |> $(CP) -f %f %o |> $(INSTALL_DIR)/%b
```

This copies `app.exe` to `bin/app.exe`. Install rules follow the usual target
selection and incremental rebuild checks.

### Tracked install tasks

Use `defineinstall` for a shell recipe whose inputs and outputs are discovered
during installation. `tuporc install` checks selected tasks even if the regular
build is up to date. Both `tuporc parse` and `tuporc build` record definitions
and leave pending tasks and retirement cleanup for the next installation.

```make
defineinstall install_python :
    $(PYTHON_EXEC) makepython $(HW_PROJ)
endinstall
```

Each logical line runs in its own shell in the owning Tupfile's directory.
Use a script for commands that share shell state. List prerequisite tasks
after the optional colon, for example `defineinstall alias : install_python`.
Prefix a line with `@` to suppress echo or `-` to continue after a nonzero
exit and retry the line on the next installation.

If one install task reads a file produced by another, declare the producing
task as a predecessor, directly or transitively. Within one task, put the
producing command before the command that reads its output.

Tuporc checks previously observed files and directory contents before
rerunning a line. Use an empty staging directory for initial discovery.
Tracing cannot prevent an unexpected write, and Tuporc refuses to adopt
pre-existing files. A backend without directory enumeration support reports
incomplete discovery and retries on each selected installation. See the
[`defineinstall` specification](docs/defineinstall.md) for the ownership,
dependency and cleanup rules.

## Installing a directory tree

Use a pair of `$(tree DIR)` expressions to declare the files copied by one command.

```make
CP := cp
SOURCE_DIR := src
DEST_DIR := install

: $(tree $(SOURCE_DIR)/resources) \
    |> $(CP) -rf $(SOURCE_DIR)/resources $(DEST_DIR) \
    |> $(tree $(DEST_DIR)/resources)
```

Tuporc tracks each file under `src/resources` as an input and preserves its relative
path under `install/resources`. For example, `icons/logo.png` in the source tree
becomes `install/resources/icons/logo.png`. The destination can be absent on the
first build. Adding or removing source files updates the declared outputs.

Use one tree on each side of the command, without `foreach`. Both roots are
relative to the Tupfile. The source must exist and the destination must be
outside it. Empty directories have no file outputs. An empty source tree is
watched and the command runs once it contains files.
