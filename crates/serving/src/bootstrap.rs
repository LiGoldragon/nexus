//! The frame a Nexus is started with.

use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::FileTypeExt;

use nexus_exchange::{ExchangeError, ValueRestoring};
use signal::{FrameCapacity, FrameReading};

use crate::generated::Bootstrap;
pub use crate::generated::BootstrapReading;

/// The one bootstrap frame the pair launcher writes is read within Signal's
/// largest frame.
impl BootstrapReading for Bootstrap {
    fn read_bootstrap<Input: Read>(mut input: Input) -> Result<Self, ExchangeError> {
        input
            .read_frame(FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES))?
            .restored()
    }
}

/// The binary reply on the private, full-duplex bootstrap channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum BootstrapReply {
    /// This member's two sockets listen.
    Listening = 1,
}

impl TryFrom<u8> for BootstrapReply {
    type Error = io::Error;

    fn try_from(byte: u8) -> io::Result<Self> {
        if byte == Self::Listening as u8 {
            Ok(Self::Listening)
        } else {
            Err(io::ErrorKind::InvalidData.into())
        }
    }
}

/// The child's one reply to its launcher, separate from the public and meta
/// interfaces. It survives closing the input after reading the bootstrap.
pub struct BootstrapReturn(File);

pub trait BootstrapReturning: Sized {
    /// Keeps the connected socket's write side. A standalone bootstrap on a
    /// one-way input has no return channel.
    fn from_bootstrap_channel(channel: &impl AsFd) -> io::Result<Option<Self>>;

    /// Reports the child's startup event and closes its return channel.
    fn report(self, reply: BootstrapReply) -> io::Result<()>;
}

impl BootstrapReturning for BootstrapReturn {
    fn from_bootstrap_channel(channel: &impl AsFd) -> io::Result<Option<Self>> {
        let channel = File::from(channel.as_fd().try_clone_to_owned()?);
        Ok(channel
            .metadata()?
            .file_type()
            .is_socket()
            .then_some(Self(channel)))
    }

    fn report(mut self, reply: BootstrapReply) -> io::Result<()> {
        self.0.write_all(&[reply as u8])
    }
}
