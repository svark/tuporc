# tuporc

Tuporc orchestrates the execution of multiple compilation steps inferred from latest source code changes.
It follows Mozilla tup build idea to track file changes and dependencies both statically and dynamically thereby
minimize unnecessary recompilation by tracking dependencies and only rebuilding what is necessary.

During an update, Tuporc shows one progress indicator and prints each completed rule and its
output above it. Failed rules are labeled with their working directory, command, and failure
reason; the same rule output is available when output is redirected.

## Installing after a successful build

Prefix a rule with `install` to defer it until `tuporc upd` has finished all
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
during installation. A successful `tuporc upd` runs selected tasks after the
regular build. Running `tuporc parse` only records their definitions.

```make
defineinstall install_python :
    $(PYTHON_EXEC) makepython $(HW_PROJ)
endinstall
```

Each logical line runs in its own shell in the owning Tupfile's directory.
Use a script for commands that share shell state. List prerequisite tasks
after the optional colon, for example `defineinstall alias : install_python`.
Prefix a line with `@` to suppress echo or `-` to continue after a nonzero
exit and retry the line on the next update.

Tuporc checks previously observed files and directory contents before
rerunning a line. Use an empty staging directory for initial discovery.
Tracing cannot prevent an unexpected write, and Tuporc refuses to adopt
pre-existing files. A backend without directory enumeration support reports
incomplete discovery and retries on each selected update. See the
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
