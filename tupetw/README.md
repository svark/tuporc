# Process and file access tracing

`tupetw` provides one client API backed by ETW on Windows and eBPF on
64-bit Linux. Both backends require tracing privileges. Unsupported platforms
return `TraceError::UnsupportedPlatform` when starting a session.

## Collect one command's accesses

```rust,no_run
use std::{error::Error, process::Command};
use tupetw::FileAccessTracker;

fn main() -> Result<(), Box<dyn Error>> {
    let root = std::env::current_dir()?;
    let tracker = FileAccessTracker::start(std::process::id())?;
    let mut child = Command::new("sh")
        .args(["-c", "cat input > output"])
        .spawn()?;
    let id = child.id();
    let status = child.wait()?;
    let accesses = tracker.finish(Some(id), &root)?;
    println!("status: {status}, reads: {:?}, writes: {:?}", accesses.reads, accesses.writes);
    Ok(())
}
```

Start the tracker **before spawning** the command. `finish` stops the backend,
drains its buffered events, and returns deduplicated paths relative to `root`.
It includes the command's descendants and excludes other command trees and
paths outside the root. Open events count as read dependencies. Read and write
sets can overlap. Drop also stops a session, including after a spawn failure.

Call `finish` after relevant descendants have finished. A shell that leaves
background work running must explicitly wait for that work. Windows collection
sessions are serialized; Linux sessions can overlap.

`tuprs` traces `$(shell-io ...)`. Reads feed its parse dependency list; writes
are available through `ResolvedRules::get_shell_files_written()`. Use
`$(shell-noio ...)` for commands that do not read or write build files; it skips
ETW startup. Bare `$(shell ...)` expressions are rejected, so each shell command
must declare whether it needs file-access tracking. The parser logs tracing
failures and continues evaluating traced shell commands.

## Consume events directly

The existing `DynDepTracker::build(root_pid, sender)`, `start_and_process()`,
and `stop()` API works on both platforms. `try_stop()` additionally returns
shutdown errors and, on Linux, detected event loss. A tracker is started once;
create a new tracker for another session. Stop runs automatically on drop.

`EventHeader` retains its existing event type and PID/generation accessors.
For **all** events, `get_parent_process_id()` identifies the first child of
the tracing root that owns the event's process tree, rather than necessarily
the immediate parent. The first child's owner is itself. Use the corresponding
generation accessors when identifying lifetimes because PIDs can be reused.
`get_child_cnt()` on exit is the number of live tasks remaining in that tree.
Linux includes threads in task creation/exit events and translates IDs into the
tracer's PID namespace, including under WSL and containers.

Prefer `get_path()` when processing filenames: it preserves Unix filename
bytes. `get_file_path()` remains available for existing clients and uses a
lossy string representation for non-UTF-8 Unix names.

## Linux build and runtime requirements

The build script compiles `bpf/trace.bpf.c` using a Clang with a BPF target and
embeds the object in the Rust binary. Aya loads and relocates the CO-RE program
against the running kernel. No nightly Rust, libbpf installation, generated
`vmlinux.h`, or runtime compiler is required.

The BPF program is licensed under Apache-2.0, like the crate. It uses typed BTF
tracepoints and CO-RE field reads rather than GPL-only BPF helpers, so its BPF
ELF license is `Apache-2.0`.

- Set `BPF_CLANG` to select a compiler, such as `clang-20`.
- Alternatively set `TUPETW_BPF_OBJECT` to an already compiled compatible
  object, including when cross compiling. Its endianness must match the target.
- The running kernel needs `/sys/kernel/btf/vmlinux`, BPF ring buffers,
  raw tracepoints, BPF trampolines, and `CONFIG_SECURITY` with traceable
  `security_file_open` and `security_file_permission` functions.
- Run as root or grant the BPF/performance tracing capabilities permitted by
  the kernel's security policy. Permission or missing feature errors are
  returned at startup; there is no automatic fallback to an untraced process.

For example, from a Linux checkout:

```sh
cargo build -p tupetw --example trace-command
printf 'example\n' > input
sudo target/debug/examples/trace-command sh -c 'cat input > output'
```

The backend has been exercised on the WSL2 6.18 kernel. Other kernels must
provide the features and attachment points above.

`cargo test -p tupetw` runs the event decoding and ownership tests without
privileges. The Linux kernel integration test is ignored by default; run
`cargo test -p tupetw --test linux_tracing -- --ignored` with tracing privileges
to exercise concurrent sessions, nested processes, reads, creation, and truncation.

## Linux tracing daemon

For an unprivileged build user, run Tuporc's Linux tracing daemon as an
administrator. The daemon loads a separate trace for each authenticated client
and forwards file events over a local Unix socket. Tuporc still starts and
runs each build command in the invoking user's process.

```sh
# As root, set the UID and primary GID of the build user.
tuporc trace-daemon serve --uid 1000 --gid 1000

# In the build user's shell.
tuporc trace-daemon status
tuporc trace-daemon stop
```

The runtime socket is under `/run/tuporc-trace`. The daemon checks the
socket's peer credentials and requires kernel support for `SO_PEERPIDFD`.
Stopping the daemon allows active traces to complete.

## Linux event semantics and limits

Process fork/exec/exit hooks maintain ownership and task counts in BPF maps.
File hooks resolve regular file paths with `bpf_d_path`, avoiding a userspace
race against process exit or file descriptor reuse. Successful file permission
checks report read/write **intent**: later stages of the operation can still
fail. Successful opens with creation/truncation flags also report a write,
including empty outputs. This is conservative dependency tracking, not an audit
of successfully transferred bytes.

For files created with `O_CREAT | O_EXCL`, the Linux backend pairs
successful unlinks of the same directory entry with its creation by the
same rule. A rename or hard-link attempt disqualifies that pair. Tuporc
still verifies writes to files left behind and checks whether another
rule read a temporary file.

The backend does not trace general metadata changes, directory and failed
pathname lookups, or writes made only through shared memory mappings.
I/O executed by unrelated kernel workers can also be missed.

### Diagnosing Linux trace loss

Any lost record fails the trace. The daemon sends the details to the build
client, which includes them in the normal build error in `build.log`. Local
tracing returns `TraceError::LinuxEventsLost` from `try_stop` or `finish`.

The error reports the total lost, events drained, elapsed trace time and each
nonzero cause across all CPUs. Each cause includes one representative sample.
`pid` identifies the affected task and `owner_pid` identifies the direct child
of the tracing root that owns its process tree. `current_comm` is the kernel
task name at the probe (up to 15 bytes, possibly the parent at fork). The
sample includes the kernel error when available. It may differ across CPUs.

| Counter | What to check |
| --- | --- |
| `ring_file`, `ring_process` | File or process events could not enter the 32 MiB session ring. With EAGAIN (11), a burst or slow consumer likely filled it. Retry with fewer jobs and set `TUPORC_TRACE_STATS=1` to log queue sizes and event rates. |
| `path_resolution` | The kernel could not resolve a regular file path. For ENAMETOOLONG (36), shorten the absolute path. The limit is 4,096 bytes including the terminator. |
| `owner_insert`, `task_insert`, `exec_update` | Process tracking map updates failed. Check the kernel error, concurrent task count (65,536 entries per map) and memory pressure. |
| `owner_missing`, `exec_pid` | A process-tree counter was missing at fork or PID namespace translation failed during exec. Check process lifetime and namespace changes. |
| `scratch_lookup` | The per-CPU buffer for resolving a path was unavailable. Check the BPF maps and daemon build. |

The reader polls the ring when idle and drains bursts continuously. Loss
counters are stored separately from the ring so they survive an overflow.

The daemon embeds the BPF program and runs the ring reader. Deploy and restart
the daemon after changing either one. Rebuilding just the client leaves an
already running daemon unchanged. To exercise the installed daemon as the build
user, run the Linux tests from the Tuporc checkout with the daemon running.

~~~sh
cargo test -p tupetw --test linux_tracing -- --ignored --test-threads=1
~~~
