//! Tells when the last process that inherited a lease's locks is gone.
//!
//! The command inherits the lease's lock files, so a process it leaves behind keeps the lease,
//! also after `setsid`. Probing the locks cannot show that: the next run may already hold them.
//! So the command inherits the write end of a pipe together with the locks. The pipe hangs up
//! when the last holder exits or closes its inherited files.

use std::io::{PipeReader, PipeWriter};
use std::os::unix::io::{AsRawFd, RawFd};
use std::time::Duration;

pub(crate) struct LeaseHolders {
    reader: PipeReader,
    writer: Option<PipeWriter>,
}

impl LeaseHolders {
    /// `None` when the system has no pipe to give.
    pub fn watch() -> Option<Self> {
        let (reader, writer) = std::io::pipe().ok()?;
        Some(Self {
            reader,
            writer: Some(writer),
        })
    }

    /// The end the command must inherit; close-on-exec until the caller clears that.
    pub fn inherited_fd(&self) -> Option<RawFd> {
        self.writer.as_ref().map(AsRawFd::as_raw_fd)
    }

    /// Whether every process that inherited the locks let go of them within `limit`.
    pub fn gone_within(&mut self, limit: Duration) -> bool {
        self.writer = None;
        let mut poll = libc::pollfd {
            fd: self.reader.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ready = unsafe { libc::poll(&mut poll, 1, limit.as_millis() as libc::c_int) };
        // An interrupted or failed wait is no evidence that they are gone.
        ready > 0 && poll.revents & libc::POLLHUP != 0
    }
}
