# tuporc

Tuporc orchestrates the execution of multiple compilation steps inferred from latest source code changes.
It follows Mozilla tup build idea to track file changes and dependencies both statically and dynamically thereby
minimize unnecessary recompilation by tracking dependencies and only rebuilding what is necessary.

During an update, Tuporc shows one progress indicator and prints each completed rule and its
output above it. Failed rules are labeled with their working directory, command, and failure
reason; the same rule output is available when output is redirected.
