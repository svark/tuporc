// SPDX-License-Identifier: Apache-2.0
// Minimal CO-RE declarations: no generated vmlinux.h or system headers needed.
// Field offsets are relocated against the running kernel's BTF by Aya.
typedef unsigned int u32;
typedef unsigned long long u64;
#define SEC(name) __attribute__((section(name), used))
#define INLINE static __inline __attribute__((always_inline))
#define CORE __attribute__((preserve_access_index))
#define UINT(name, value) int (*name)[value]
#define TYPE(name, value) value *name

// BTF tracepoint programs receive an array of typed arguments as their context.
// This wrapper preserves those argument types for CO-RE and verifier checks.
#define BPF_PROG1(name, t1, a1) \
    int name(u64 *ctx); \
    INLINE int ____##name(t1 a1); \
    int name(u64 *ctx) { return ____##name((t1)ctx[0]); } \
    INLINE int ____##name(t1 a1)
#define BPF_PROG2(name, t1, a1, t2, a2) \
    int name(u64 *ctx); \
    INLINE int ____##name(t1 a1, t2 a2); \
    int name(u64 *ctx) { return ____##name((t1)ctx[0], (t2)ctx[1]); } \
    INLINE int ____##name(t1 a1, t2 a2)
#define BPF_PROG3(name, t1, a1, t2, a2, t3, a3) \
    int name(u64 *ctx); \
    INLINE int ____##name(t1 a1, t2 a2, t3 a3); \
    int name(u64 *ctx) { return ____##name((t1)ctx[0], (t2)ctx[1], (t3)ctx[2]); } \
    INLINE int ____##name(t1 a1, t2 a2, t3 a3)

struct dentry;
struct path { void *mnt; struct dentry *dentry; } CORE;
struct renamedata { struct dentry *old_dentry; struct dentry *new_dentry; } CORE;
struct inode { unsigned short i_mode; } CORE;
struct file { struct path f_path; struct inode *f_inode; unsigned int f_flags; } CORE;
struct ns_common { u32 inum; } CORE;
struct pid_namespace { struct ns_common ns; } CORE;
struct upid { int nr; struct pid_namespace *ns; } CORE;
struct pid { u32 level; struct upid numbers[1]; } CORE;
struct task_struct {
    int pid;
    struct task_struct *group_leader;
    struct pid *thread_pid;
    u64 start_boottime;
} CORE;

static void *(*map_lookup)(void *, const void *) = (void *)1;
static long (*map_update)(void *, const void *, const void *, u64) = (void *)2;
static long (*map_delete)(void *, const void *) = (void *)3;
static u64 (*pid_tgid)(void) = (void *)14;
static long (*current_comm)(char *, u32) = (void *)16;
static long (*ring_output)(void *, void *, u64, u64) = (void *)130;
static long (*d_path)(struct path *, char *, u32) = (void *)147;
static long (*get_func_ret)(void *, u64 *) = (void *)184;

// Stable wire format, decoded explicitly in Rust (native target endianness).
struct header { u64 process; u64 owner; u32 kind; u32 remaining; u32 path_len; u32 reserved; };
struct event { struct header header; char path[4096]; };
struct task_state { u64 process; u64 owner; };
struct configuration { u32 root; u32 namespace_inum; };

enum { EXCLUSIVE_CREATE = 9, EXCLUSIVE_UNLINK = 10 };

struct { UINT(type, 2); UINT(max_entries, 1); TYPE(key, u32); TYPE(value, struct configuration); } config SEC(".maps");
struct { UINT(type, 1); UINT(max_entries, 65536); TYPE(key, u32); TYPE(value, struct task_state); } tasks SEC(".maps");
struct { UINT(type, 1); UINT(max_entries, 65536); TYPE(key, u64); TYPE(value, u64); } counts SEC(".maps");
struct { UINT(type, 27); UINT(max_entries, 32 * 1024 * 1024); } events SEC(".maps");
struct { UINT(type, 6); UINT(max_entries, 1); TYPE(key, u32); TYPE(value, struct event); } scratch SEC(".maps");
// Keep this order and sample layout in sync with linux.rs. Each CPU keeps
// a count and a single example per reason, without sending more ring events.
enum loss_reason {
    RING_FILE, RING_PROCESS, PATH_RESOLUTION, SCRATCH_LOOKUP,
    OWNER_INSERT, OWNER_MISSING, TASK_INSERT, EXEC_PID, EXEC_UPDATE, LOSS_REASONS
};
struct loss_sample { u64 count; long result; u32 pid; u32 owner_pid; char comm[16]; };
struct losses { struct loss_sample reasons[LOSS_REASONS]; };
struct { UINT(type, 6); UINT(max_entries, 1); TYPE(key, u32); TYPE(value, struct losses); } lost SEC(".maps");
// Store the path seen at exclusive creation for correlation with a VFS unlink.
// Eviction leaves the ordinary write visible and cannot mark a file temporary.
struct { UINT(type, 9); UINT(max_entries, 1024); TYPE(key, u64); TYPE(value, struct event); } exclusive_files SEC(".maps");

INLINE void loss(enum loss_reason reason, long result, const struct task_state *state) {
    u32 zero = 0;
    struct losses *stats = map_lookup(&lost, &zero);
    if (!stats) return;
    struct loss_sample *sample = &stats->reasons[reason];
    if (__sync_fetch_and_add(&sample->count, 1) == 0) {
        sample->result = result;
        sample->pid = state->process >> 32;
        sample->owner_pid = state->owner >> 32;
        current_comm(sample->comm, sizeof(sample->comm));
    }
}

// BPF task IDs are in the initial PID namespace. Clients use the namespace in
// which they run (including WSL and containers), so translate at process birth.
INLINE u32 namespace_pid(struct task_struct *task, u32 namespace_inum) {
    struct pid *pid = task->thread_pid;
    if (!pid) return 0;
    u32 level = pid->level;
    for (u32 i = 0; i < 32; i++) {
        if (i > level) break;
        // Keep the member loads separate for the BTF verifier.
        const volatile struct upid *number = &pid->numbers[i];
        struct pid_namespace *ns = number->ns;
        if (ns && ns->ns.inum == namespace_inum) return number->nr;
    }
    return 0;
}

INLINE u32 namespace_tgid(struct task_struct *task, u32 namespace_inum) {
    struct task_struct *leader = task->group_leader;
    return leader ? namespace_pid(leader, namespace_inum) : 0;
}

INLINE void process_event(struct task_state *state, u32 kind, u32 remaining) {
    struct header h = { .process = state->process, .owner = state->owner,
                        .kind = kind, .remaining = remaining };
    long rc = ring_output(&events, &h, sizeof(h), 0);
    if (rc) loss(RING_PROCESS, rc, state);
}

SEC("tp_btf/sched_process_fork")
BPF_PROG2(process_fork, struct task_struct *, parent, struct task_struct *, child) {
    u32 zero = 0, parent_tid = parent->pid, tid = child->pid;
    struct configuration *settings = map_lookup(&config, &zero);
    if (!settings || namespace_tgid(child, settings->namespace_inum) == settings->root) return 0;
    u32 child_pid = namespace_pid(child, settings->namespace_inum);
    if (!child_pid) return 0;
    struct task_state state = {};
    u64 born = child->start_boottime;
    state.process = ((u64)child_pid << 32) | (u32)(born ^ (born >> 32));
    if (namespace_tgid(parent, settings->namespace_inum) == settings->root) {
        state.owner = state.process;
        u64 one = 1;
        long rc = map_update(&counts, &state.owner, &one, 0);
        if (rc) { loss(OWNER_INSERT, rc, &state); return 0; }
    } else {
        struct task_state *ancestor = map_lookup(&tasks, &parent_tid);
        if (!ancestor) return 0;
        state.owner = ancestor->owner;
        u64 *count = map_lookup(&counts, &state.owner);
        if (!count) { loss(OWNER_MISSING, 0, &state); return 0; }
        __sync_fetch_and_add(count, 1);
    }
    long rc = map_update(&tasks, &tid, &state, 0);
    if (rc) {
        u64 *count = map_lookup(&counts, &state.owner);
        if (count && __sync_fetch_and_sub(count, 1) == 1) map_delete(&counts, &state.owner);
        loss(TASK_INSERT, rc, &state);
        return 0;
    }
    process_event(&state, 3, 0);
    return 0;
}

SEC("tp_btf/sched_process_exit")
BPF_PROG1(process_exit, struct task_struct *, task) {
    u32 tid = task->pid;
    struct task_state *state = map_lookup(&tasks, &tid);
    if (!state) return 0;
    struct task_state copy = *state;
    u64 *count = map_lookup(&counts, &copy.owner);
    u64 remaining = count ? __sync_fetch_and_sub(count, 1) - 1 : 0;
    if (!remaining) map_delete(&counts, &copy.owner);
    process_event(&copy, 4, remaining);
    map_delete(&tasks, &tid);
    return 0;
}

// exec from a non-leader thread changes its TID to the thread group leader's.
SEC("tp_btf/sched_process_exec")
BPF_PROG3(process_exec, struct task_struct *, task, int, old_tid, void *, bprm) {
    u32 tid = task->pid;
    if (tid == old_tid) return 0;
    struct task_state *state = map_lookup(&tasks, &old_tid);
    if (!state) return 0;
    struct task_state copy = *state;
    u32 zero = 0;
    struct configuration *settings = map_lookup(&config, &zero);
    if (!settings) return 0;
    u32 new_pid = namespace_pid(task, settings->namespace_inum);
    if (!new_pid) { loss(EXEC_PID, 0, &copy); return 0; }
    copy.process = ((u64)new_pid << 32) | (u32)copy.process;
    long rc = map_update(&tasks, &tid, &copy, 0);
    if (rc) { loss(EXEC_UPDATE, rc, &copy); return 0; }
    map_delete(&tasks, &old_tid);
    return 0;
}

INLINE int file_event(struct file *file, u32 kind) {
    u32 tid = (u32)pid_tgid(), zero = 0;
    struct task_state *state = map_lookup(&tasks, &tid);
    if (!state || !file) return 0;
    struct inode *inode = file->f_inode;
    if (!inode) return 0;
    unsigned short mode = inode->i_mode;
    if ((mode & 0170000) != 0100000) return 0; // Regular files only.
    struct event *event = map_lookup(&scratch, &zero);
    if (!event) { loss(SCRATCH_LOOKUP, 0, state); return 0; }
    event->header = (struct header){ .process = state->process, .owner = state->owner, .kind = kind };
    long length = d_path(&file->f_path, event->path, sizeof(event->path));
    if (length <= 0 || length > sizeof(event->path)) {
        loss(PATH_RESOLUTION, length, state);
        return 0;
    }
    event->header.path_len = length;
    if (kind == EXCLUSIVE_CREATE) {
        u64 key = (u64)file->f_path.dentry;
        if (map_update(&exclusive_files, &key, event, 0)) {
            event->header.kind = 2; // No correlation available; retain a normal write.
        }
    }
    long rc = ring_output(&events, event, sizeof(struct header) + length, 0);
    if (rc) loss(RING_FILE, rc, state);
    return 0;
}

// These BTF attachment points are allowlisted by the kernel for bpf_d_path.
// Successful permission checks describe access intent; an operation may still
// fail later. Open is conservatively treated as a dependency by existing clients.
SEC("fexit/security_file_open")
int file_open(u64 *ctx) {
    if ((int)ctx[1]) return 0;
    struct file *file = (void *)ctx[0];
    file_event(file, 0);
    unsigned int flags = file->f_flags;
    // Creation and truncation can change a file without a write syscall.
    if ((flags & (0100 | 0200)) == (0100 | 0200)) { // O_CREAT | O_EXCL
        file_event(file, EXCLUSIVE_CREATE);
    } else if (flags & (0100 | 01000)) { // O_CREAT | O_TRUNC
        file_event(file, 2);
    }
    return 0;
}

SEC("fexit/security_file_permission")
int file_permission(u64 *ctx) {
    if ((int)ctx[2]) return 0;
    int mask = (int)ctx[1];
    if (mask & 4) file_event((void *)ctx[0], 1); // MAY_READ
    if (mask & 2) file_event((void *)ctx[0], 2); // MAY_WRITE
    return 0;
}

// Match the successful removal of the very same directory entry, by the
// same rule. Clear the entry even if another process deleted it.
SEC("fexit/vfs_unlink")
int exclusive_unlink(u64 *ctx) {
    u64 ret;
    if (get_func_ret(ctx, &ret) || ret) return 0;
    u64 key = ctx[2];
    struct event *event = map_lookup(&exclusive_files, &key);
    if (!event) return 0;

    u32 tid = (u32)pid_tgid();
    struct task_state *state = map_lookup(&tasks, &tid);
    if (state && state->owner == event->header.owner) {
        u32 length = event->header.path_len;
        if (length > 0 && length <= sizeof(event->path)) {
            event->header.kind = EXCLUSIVE_UNLINK;
            event->header.process = state->process;
            long rc = ring_output(&events, event, sizeof(struct header) + length, 0);
            if (rc) loss(RING_FILE, rc, state);
        }
    }
    map_delete(&exclusive_files, &key);
    return 0;
}

// A moved or hard-linked file might leave a different persistent output.
// Do not claim it was temporary, even if its directory entry is later unlinked.
SEC("fentry/vfs_rename")
BPF_PROG1(exclusive_rename, struct renamedata *, rename) {
    if (!rename) return 0;
    u64 old = (u64)rename->old_dentry, new = (u64)rename->new_dentry;
    map_delete(&exclusive_files, &old);
    map_delete(&exclusive_files, &new);
    return 0;
}

SEC("fentry/vfs_link")
int exclusive_link(u64 *ctx) {
    u64 key = ctx[0];
    map_delete(&exclusive_files, &key);
    return 0;
}

// Reading kernel task_struct fields from BTF tracepoints is GPL-only in the
// Linux verifier. This BPF object therefore needs a GPL-compatible license;
// the surrounding tupetw crate and project remain Apache-2.0.
char LICENSE[] SEC("license") = "GPL";
