//! Tells when the last process that inherited a lease's locks is gone.
//!
//! The command inherits the lease's lock files, so a process it leaves behind keeps the lease,
//! also after `setsid`. Probing the locks cannot show that: the next run may already hold them.
//! So the command inherits the write end of a pipe together with the locks. The pipe hangs up
//! when the last holder exits or closes its inherited files.
//!
//! The pipe only stands in for the locks: a process that closes it but keeps a lock is not seen.

use std::io::{PipeReader, PipeWriter};
use std::os::unix::io::{AsRawFd, RawFd};
use std::time::Duration;

pub(crate) enum LeaseHolders {
    /// The lease has no locks to inherit.
    Nobody,
    /// The supervisor drops its write end with the first look.
    Watched(PipeReader, Option<PipeWriter>),
    /// There is no way to tell.
    Unwatched,
}

impl LeaseHolders {
    pub fn watch() -> Self {
        match std::io::pipe() {
            Ok((reader, writer)) => Self::Watched(reader, Some(writer)),
            Err(_) => Self::Unwatched,
        }
    }

    /// The end the command must inherit; close-on-exec until the caller clears that.
    pub fn inherited_fd(&self) -> Option<RawFd> {
        match self {
            Self::Watched(_, writer) => writer.as_ref().map(AsRawFd::as_raw_fd),
            Self::Nobody | Self::Unwatched => None,
        }
    }

    /// Whether every process that inherited the locks let go of them within `limit`.
    pub fn gone_within(&mut self, limit: Duration) -> Option<bool> {
        let (reader, writer) = match self {
            Self::Nobody => return Some(true),
            Self::Unwatched => return None,
            Self::Watched(reader, writer) => (reader, writer),
        };
        *writer = None;
        let mut poll = libc::pollfd {
            fd: reader.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ready = unsafe { libc::poll(&mut poll, 1, limit.as_millis() as libc::c_int) };
        // An interrupted or failed wait is no evidence that they are gone.
        Some(ready > 0 && poll.revents & libc::POLLHUP != 0)
    }
}
