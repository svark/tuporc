# tuporc

Tuporc orchestrates the execution of multiple compilation steps inferred from latest source code changes.
It follows Mozilla tup build idea to track file changes and dependencies both statically and dynamically thereby
minimize unnecessary recompilation by tracking dependencies and only rebuilding what is necessary.

## Building and installing

Run `tuporc build` to scan, parse and execute regular rules. Bare `tuporc`
builds the current directory. Run `tuporc install` to build and verify the
selected targets first, then run pending install steps. Both commands accept
the same directory targets and build options.

If a script used `tuporc upd`, switch it to `tuporc install` to keep the
previous behavior or `tuporc build` to skip installation.

During a build, Tuporc shows one progress indicator and prints each completed rule and its
output above it. Failed rules are labeled with their working directory, command, and failure
reason; the same rule output is available when output is redirected.

When one rule reads another rule's output in the same phase, the Tupfile must establish their
execution order. A primary input, an order-only input after `|`, or a group
dependency can establish that order, including through intermediate rules.
For example, the compiler can read `generated.h` through this group dependency.

```make
: schema.txt |> generate %f > %o |> generated.h <headers>
: main.c | <headers> |> cc -c %f -o %o |> main.o
```

Tuporc reports a missing dependency if only a previous trace connects the
rules. This check includes writes to excluded paths and Windows `.pdb` files.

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

Prefix a rule with `install` to defer it until `tuporc install` has finished all
selected regular rules and verified their file I/O.

```make
EXEC := app.exe
CP := cp
INSTALL_DIR := bin

install : $(EXEC) |> $(CP) -f %f %o |> $(INSTALL_DIR)/%b
```

This copies `app.exe` to `bin/app.exe`. Install rules follow the usual target
selection and incremental rebuild checks. A failed build skips installation,
even with `-k`. If a regular rule needs an install rule's output, make the
producer a regular rule too.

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

Installation starts after the build finishes, so install steps can read plain
workspace files and any build output implicitly, including excluded files
and `.pdb` files. Within installation, declare the producing task as a
predecessor, directly or transitively. Within one task, put the producing
command before the command that reads its output.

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
