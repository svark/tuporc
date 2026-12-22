#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Barrier};
use tupetw::FileAccessTracker;

struct Workspace(PathBuf);

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "requires the Linux tracing daemon or BPF tracing privileges"]
fn drains_bursts_of_small_file_reads() {
    let root = std::env::temp_dir().join(format!("tupetw-burst-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let workspace = Workspace(root);
    let input = workspace.0.join("burst-input");
    std::fs::write(&input, vec![0u8; 200_000]).unwrap();
    let tracker = FileAccessTracker::start(std::process::id()).unwrap();
    // Force one permission event per byte, well beyond a single reader batch.
    let mut child = Command::new("dd")
        .args(["if=burst-input", "of=/dev/null", "bs=1", "status=none"])
        .current_dir(&workspace.0)
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(child.wait().unwrap().success());
    let accesses = tracker.finish(Some(pid), &workspace.0).unwrap();
    assert!(accesses.reads.contains(&PathBuf::from("burst-input")));
}

#[test]
#[ignore = "requires the Linux tracing daemon or BPF tracing privileges"]
fn reports_ring_pressure_when_consumer_stalls() {
    let root = std::env::temp_dir().join(format!("tupetw-stall-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let workspace = Workspace(root);
    // Long records fill the 32 MiB ring while the receiver is deliberately idle.
    let input = "x".repeat(200);
    std::fs::write(workspace.0.join(&input), vec![0u8; 200_000]).unwrap();
    let (sender, events) = crossbeam_channel::bounded(1);
    let mut tracker = tupetw::DynDepTracker::build(std::process::id(), sender);
    tracker.start_and_process().unwrap();
    let status = Command::new("dd")
        .arg(format!("if={input}"))
        .args(["of=/dev/null", "bs=1", "status=none"])
        .current_dir(&workspace.0)
        .status();
    let reader = std::thread::spawn(move || events.iter().count());
    let stopped = tracker.try_stop();
    assert!(reader.join().unwrap() > 0);
    assert!(status.unwrap().success());
    let message = stopped.unwrap_err().to_string();
    assert!(message.contains("ring_file="), "{message}");
    assert!(message.contains("ring buffer pressure"), "{message}");
    assert!(!message.contains("path_resolution="), "{message}");
}

#[test]
#[ignore = "requires the Linux tracing daemon or BPF tracing privileges"]
fn reports_overlong_paths_separately_from_ring_pressure() {
    let root = std::env::temp_dir().join(format!("tupetw-long-path-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let workspace = Workspace(root);
    let tracker = FileAccessTracker::start(std::process::id()).unwrap();
    // Relative operations succeed even when the resolved path exceeds PATH_MAX.
    let script = r#"
        set -e
        part=$(printf '%0220d' 0)
        i=0
        while [ "$i" -lt 20 ]; do
            mkdir "$part"
            cd -P "$part"
            i=$((i+1))
        done
        echo sample > file
    "#;
    let mut child = Command::new("sh")
        .args(["-c", script])
        .current_dir(&workspace.0)
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(child.wait().unwrap().success());
    let message = tracker
        .finish(Some(pid), &workspace.0)
        .unwrap_err()
        .to_string();
    assert!(message.contains("path_resolution="), "{message}");
    assert!(message.contains(&format!("owner_pid={pid}")), "{message}");
    assert!(!message.contains("ring buffer pressure"), "{message}");
}

#[test]
#[ignore = "requires a Linux BTF kernel and BPF tracing privileges"]
fn captures_descendants_and_isolates_concurrent_sessions() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root =
        Workspace(std::env::temp_dir().join(format!("tupetw-{}-{unique}", std::process::id())));
    std::fs::create_dir(&root.0).unwrap();
    for index in 0..2 {
        std::fs::write(root.0.join(format!("input-{index}")), b"input").unwrap();
    }
    let trackers: Vec<_> = (0..2)
        .map(|_| FileAccessTracker::start(std::process::id()).unwrap())
        .collect();
    let barrier = Arc::new(Barrier::new(2));
    std::thread::scope(|scope| {
        for (index, tracker) in trackers.into_iter().enumerate() {
            let root = &root.0;
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                let script = format!(
                    "sh -c 'cat input-{index} > output-{index}'; : > empty-{index}; touch created-{index}"
                );
                let mut child = Command::new("sh").args(["-c", &script]).current_dir(root).spawn().unwrap();
                let pid = child.id();
                assert!(child.wait().unwrap().success());
                let accesses = tracker.finish(Some(pid), root).unwrap();
                assert!(accesses.reads.contains(&PathBuf::from(format!("input-{index}"))));
                for prefix in ["output", "empty", "created"] {
                    assert!(accesses.writes.contains(&PathBuf::from(format!("{prefix}-{index}"))),
                        "missing {prefix}-{index} in {:?}", accesses.writes);
                }
                let other = 1 - index;
                assert!(!accesses.reads.contains(&PathBuf::from(format!("input-{other}"))));
                assert!(!accesses.writes.contains(&PathBuf::from(format!("output-{other}"))));
            });
        }
    });
}
