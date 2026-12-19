//! The launcher sends one Signal frame and the child answers on that same
//! connection. There is no mark or second descriptor in the request.

use std::fs::File;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream;

use nexus_exchange::{ExchangeError, ValueRestoring};
use signal::{FrameCapacity, FrameReading, FrameWriting, Restorable, Signal, Signalizable};

use crate::generated::BootstrapReply;

fn bootstrap_capacity() -> FrameCapacity {
    FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES)
}

/// The decoded startup frame and the obligation to answer its sender.
///
/// A Nexus cannot extract its reply channel or use the translator's reply.
///
/// ```compile_fail
/// use nexus_serving::{Bootstrap, Bootstrapped};
/// fn discard_reply(startup: Bootstrapped<Bootstrap>) {
///     let _ = startup.into_parts();
/// }
/// ```
///
/// ```compile_fail
/// use nexus_serving::{Bootstrap, Bootstrapped};
/// fn wrong_role(startup: Bootstrapped<Bootstrap>) {
///     startup.translator_acknowledged();
/// }
/// ```
/// ```compile_fail
/// use nexus_exchange::Named;
/// use nexus_serving::{Bootstrap, Bootstrapped};
/// fn skip_matrix<Component: Named>(startup: Bootstrapped<Bootstrap>) {
///     let _ = startup.bind_listeners::<Component>();
/// }
/// ```
#[must_use = "a decoded bootstrap must be used to start its member and report readiness"]
pub struct Bootstrapped<Value> {
    value: Value,
    reply: BootstrapReturn,
}

impl<Value> Bootstrapped<Value>
where
    Value: rkyv::Archive,
    Signal<Value>: Restorable<Value>,
{
    /// Decodes the whole frame before keeping the input's own descriptor
    /// for the reply. The caller can close the original input after this.
    pub fn read(mut input: impl Read + AsFd) -> Result<Self, ExchangeError> {
        let value = input.read_frame(bootstrap_capacity())?.restored()?;
        let reply = BootstrapReturn(input.as_fd().try_clone_to_owned());
        Ok(Self { value, reply })
    }
}

impl<Value> Bootstrapped<Value> {
    pub fn value(&self) -> &Value {
        &self.value
    }

    pub(crate) fn into_parts(self) -> (Value, BootstrapReturn) {
        (self.value, self.reply)
    }
}

/// A startup value defined by the translator's serving library. The Nexus's
/// own `Bootstrap` does not implement this trait: only its Listeners report
/// Nexus readiness.
pub trait TranslatorBootstrapValue {}

impl<Value: TranslatorBootstrapValue> Bootstrapped<Value> {
    /// Tells the launcher after both translator listeners are bound and the
    /// Nexus has acknowledged Listening.
    pub fn translator_acknowledged(self) {
        self.reply.report(BootstrapReply::TranslatorAcknowledged);
    }
}

/// The launcher writes the bootstrap frame, then leaves the return
/// direction of the same connection open.
pub trait BootstrapSending {
    fn send_bootstrap(&mut self, value: &impl Signalizable) -> Result<(), ExchangeError>;
}

impl BootstrapSending for UnixStream {
    fn send_bootstrap(&mut self, value: &impl Signalizable) -> Result<(), ExchangeError> {
        write_startup_frame(self, value)?;
        self.shutdown(Shutdown::Write)?;
        Ok(())
    }
}

fn write_startup_frame(
    output: &mut impl Write,
    value: &impl Signalizable,
) -> Result<(), ExchangeError> {
    let body = value
        .signalize()
        .map_err(|error| ExchangeError::Archive(format!("{error:?}")))?;
    output.write_frame(&body, bootstrap_capacity())?;
    Ok(())
}

/// A local duplicate of the input, or the reason it could not be kept.
pub(crate) struct BootstrapReturn(io::Result<OwnedFd>);

impl BootstrapReturn {
    pub(crate) fn nexus_listening(self) {
        self.report(BootstrapReply::NexusListening);
    }

    fn report(self, reply: BootstrapReply) {
        if let Err(error) = self.send(&reply) {
            eprintln!("{:?}", (BootstrapDiagnostic::ReplyNotSent, reply, error));
        }
    }

    fn send(self, reply: &BootstrapReply) -> Result<(), ExchangeError> {
        let input = File::from(self.0?);
        if !input.metadata()?.file_type().is_socket() {
            return Err(io::Error::from(io::ErrorKind::NotConnected).into());
        }
        write_startup_frame(&mut UnixStream::from(OwnedFd::from(input)), reply)
    }
}

#[derive(Debug)]
enum BootstrapDiagnostic {
    ReplyNotSent,
}
