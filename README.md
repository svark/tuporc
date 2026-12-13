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
