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
