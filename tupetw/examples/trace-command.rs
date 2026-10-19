//! Run with tracing privileges: cargo run -p tupetw --example trace-command -- sh -c 'cat input > output'
use std::error::Error;
use std::process::Command;
use tupetw::FileAccessTracker;

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let program = args
        .next()
        .ok_or("usage: trace-command PROGRAM [ARG ...]")?;
    let root = std::env::current_dir()?;
    let tracker = FileAccessTracker::start(std::process::id())?;
    let mut child = Command::new(program).args(args).spawn()?;
    let id = child.id();
    let status = child.wait()?;
    let accesses = tracker.finish(Some(id), &root)?;
    for path in accesses.reads {
        println!("read\t{}", path.display());
    }
    for path in accesses.writes {
        println!("write\t{}", path.display());
    }
    if !status.success() {
        return Err(format!("command failed with {status}").into());
    }
    Ok(())
}
