use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);
static HANDLER: OnceLock<()> = OnceLock::new();

pub(crate) fn requested() -> bool {
    HANDLER.get_or_init(|| {
        if let Err(error) = ctrlc::try_set_handler(|| {
            INTERRUPTED.store(true, Ordering::Relaxed);
            crate::build_log::stderr(format_args!("Ctrl-C pressed, cancelling..."));
        }) {
            log::warn!("Could not install Ctrl-C handler: {error}");
        }
    });
    INTERRUPTED.load(Ordering::Relaxed)
}

pub(crate) fn check() -> eyre::Result<()> {
    eyre::ensure!(!requested(), "Interrupted by user (Ctrl-C)");
    Ok(())
}
