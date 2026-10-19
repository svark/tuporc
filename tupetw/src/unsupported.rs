use crate::{EventHeader, TraceError};

/// Placeholder returning an explicit error on unsupported operating systems.
pub struct DynDepTracker;

impl DynDepTracker {
    /// Construct a tracker; platform support is checked when starting it.
    pub fn build(_: u32, _: crossbeam_channel::Sender<EventHeader>) -> Self {
        Self
    }

    /// Return an unsupported platform error.
    pub fn start_and_process(&mut self) -> Result<(), TraceError> {
        Err(TraceError::UnsupportedPlatform)
    }

    /// Stop a session, if one exists.
    pub fn try_stop(&mut self) -> Result<(), TraceError> {
        Ok(())
    }

    /// Stop a session, if one exists.
    pub fn stop(&mut self) {}
}
