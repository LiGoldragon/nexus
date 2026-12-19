//! A process starts with one Signal frame. Its launcher can attach a one-shot
//! return capability to the first byte without changing the frame.

use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;

use nexus_exchange::{ExchangeError, ValueRestoring};
use rustix::fs::fstat;
use rustix::io::Errno;
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use signal::{
    Framable, FrameCapacity, FrameReading, FrameWriting, Restorable, Signal, Signalizable,
};

pub use crate::generated::BootstrapReading;
use crate::generated::{Bootstrap, BootstrapReply};

/// The one bootstrap frame the pair launcher writes is read within Signal's
/// largest frame.
impl BootstrapReading for Bootstrap {
    fn read_bootstrap<Input: Read>(mut input: Input) -> Result<Self, ExchangeError> {
        input.read_frame(bootstrap_capacity())?.restored()
    }
}

fn bootstrap_capacity() -> FrameCapacity {
    FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES)
}

/// The decoded startup frame, with a return channel only if its sender
/// explicitly attached one. A plain file, pipe, or socket can carry the
/// same frame for a standalone process.
pub struct Bootstrapped<Value> {
    value: Value,
    reply: Option<BootstrapReturn>,
}

impl<Value> Bootstrapped<Value>
where
    Value: rkyv::Archive,
    Signal<Value>: Restorable<Value>,
{
    /// Reads from the original, unread bootstrap input, not from a buffer
    /// into which any of the input's bytes were already read.
    pub fn read(mut input: impl Read + AsFd) -> Result<Self, ExchangeError> {
        let mut first = [0];
        let mut storage = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = RecvAncillaryBuffer::new(&mut storage);
        let received = loop {
            match recvmsg(
                &input,
                &mut [IoSliceMut::new(&mut first)],
                &mut control,
                RecvFlags::CMSG_CLOEXEC,
            ) {
                Err(Errno::INTR) => continue,
                Err(Errno::NOTSOCK) => {
                    let value = input.read_frame(bootstrap_capacity())?.restored()?;
                    return Ok(Self { value, reply: None });
                }
                result => break result.map_err(io::Error::from)?,
            }
        };
        if received.bytes == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }

        // A pair passes this very endpoint. Unrelated descriptors are closed,
        // not used as destinations; received descriptors are close-on-exec.
        let mut reply = None;
        for message in control.drain() {
            if let RecvAncillaryMessage::ScmRights(descriptors) = message {
                let channel = fstat(&input).map_err(io::Error::from)?;
                for descriptor in descriptors {
                    let target = fstat(&descriptor).map_err(io::Error::from)?;
                    if channel.st_dev == target.st_dev && channel.st_ino == target.st_ino {
                        reply = Some(BootstrapReturn(UnixStream::from(descriptor)));
                    }
                }
            }
        }
        let value = first
            .as_slice()
            .chain(input)
            .read_frame(bootstrap_capacity())?
            .restored()?;
        Ok(Self { value, reply })
    }
}

impl<Value> Bootstrapped<Value> {
    pub fn value(&self) -> &Value {
        &self.value
    }

    pub fn into_parts(self) -> (Value, Option<BootstrapReturn>) {
        (self.value, self.reply)
    }
}

/// The launcher sends one frame and attaches the member's end of the same
/// socket as its reply capability. Then only the return direction stays open.
pub trait BootstrapSending {
    fn send_bootstrap(
        &mut self,
        member: &UnixStream,
        value: &impl Signalizable,
    ) -> Result<(), ExchangeError>;
}

impl BootstrapSending for UnixStream {
    fn send_bootstrap(
        &mut self,
        member: &UnixStream,
        value: &impl Signalizable,
    ) -> Result<(), ExchangeError> {
        let frame = value
            .signalize()
            .map_err(|error| ExchangeError::Archive(format!("{error:?}")))?
            .framed(bootstrap_capacity())?;
        let mut storage = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = SendAncillaryBuffer::new(&mut storage);
        let rights = [member.as_fd()];
        assert!(control.push(SendAncillaryMessage::ScmRights(&rights)));
        let sent = loop {
            match sendmsg(
                &*self,
                &[IoSlice::new(&frame[..1])],
                &mut control,
                SendFlags::NOSIGNAL,
            ) {
                Err(Errno::INTR) => continue,
                result => break result.map_err(io::Error::from)?,
            }
        };
        if sent == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero).into());
        }
        self.write_all(&frame[sent..])?;
        self.shutdown(Shutdown::Write)?;
        Ok(())
    }
}

/// An explicit one-shot reply capability. The Nexus's listeners use it on
/// publication; the translator uses it after its Listening is acknowledged.
pub struct BootstrapReturn(UnixStream);

impl BootstrapReturn {
    pub fn translator_acknowledged(self) {
        self.report(BootstrapReply::TranslatorAcknowledged);
    }

    pub(crate) fn nexus_listening(self) {
        self.report(BootstrapReply::NexusListening);
    }

    fn report(mut self, reply: BootstrapReply) {
        let sent = reply
            .signalize()
            .map_err(|error| ExchangeError::Archive(format!("{error:?}")))
            .and_then(|body| {
                self.0
                    .write_frame(&body, bootstrap_capacity())
                    .map_err(Into::into)
            });
        if let Err(error) = sent {
            eprintln!("{:?}", (BootstrapDiagnostic::ReplyNotSent, reply, error));
        }
    }
}

#[derive(Debug)]
enum BootstrapDiagnostic {
    ReplyNotSent,
}
