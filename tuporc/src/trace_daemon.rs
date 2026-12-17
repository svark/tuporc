use clap::Subcommand;
use eyre::Result;
use std::time::Duration;
use tupetw::daemon;

#[derive(Subcommand)]
pub(crate) enum DaemonAction {
    /// Run the privileged tracing service for a specific user.
    Serve {
        #[arg(long)]
        uid: u32,
        #[arg(long)]
        gid: u32,
        /// Exit after this many seconds without clients. Zero disables the idle timeout.
        #[arg(long, default_value_t = 7200)]
        idle_timeout: u64,
    },
    /// Check the tracing service for the current user.
    Status,
    /// Stop accepting new clients and drain active traces.
    Stop,
}

pub(crate) fn manage(action: DaemonAction) -> Result<()> {
    match action {
        DaemonAction::Serve {
            uid,
            gid,
            idle_timeout,
        } => {
            daemon::serve(uid, gid, Duration::from_secs(idle_timeout))?;
        }
        DaemonAction::Status => {
            if daemon::control(false)? {
                println!("Tuporc tracing daemon is running.");
            } else {
                println!("Tuporc tracing daemon is not running.");
            }
        }
        DaemonAction::Stop => {
            if daemon::control(true)? {
                println!("Stop requested. Active traces can finish.");
            } else {
                println!("Tuporc tracing daemon is not running.");
            }
        }
    }
    Ok(())
}
