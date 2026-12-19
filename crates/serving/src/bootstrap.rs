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

use crate::generated::{BootstrapReply, TranslatorBootstrap};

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
        let reply = BootstrapReturn(Some(input.as_fd().try_clone_to_owned()));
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

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::TranslatorBootstrap {}
}

/// Only the shared `TranslatorBootstrap` can acknowledge translator readiness.
///
/// ```compile_fail,E0277
/// use nexus_serving::TranslatorBootstrapValue;
/// struct UnsharedBootstrap;
/// impl TranslatorBootstrapValue for UnsharedBootstrap {}
/// ```
pub trait TranslatorBootstrapValue: sealed::Sealed {}

impl TranslatorBootstrapValue for TranslatorBootstrap {}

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
        write_bootstrap_frame(self, value)?;
        self.shutdown(Shutdown::Write)?;
        Ok(())
    }
}

fn write_bootstrap_frame(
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
/// Once a reply is attempted the duty is spent, even if sending fails.
pub(crate) struct BootstrapReturn(Option<io::Result<OwnedFd>>);

impl BootstrapReturn {
    pub(crate) fn nexus_listening(self) {
        self.report(BootstrapReply::NexusListening);
    }

    fn report(mut self, reply: BootstrapReply) {
        if let Some(channel) = self.0.take()
            && let Err(error) = Self::send(channel, &reply)
        {
            let _ = writeln!(
                io::stderr().lock(),
                "{:?}",
                (BootstrapDiagnostic::ReplyNotSent, reply, error)
            );
        }
    }

    fn send(channel: io::Result<OwnedFd>, reply: &BootstrapReply) -> Result<(), ExchangeError> {
        let input = File::from(channel?);
        if !input.metadata()?.file_type().is_socket() {
            return Err(io::Error::from_raw_os_error(libc::ENOTSOCK).into());
        }
        write_bootstrap_frame(&mut UnixStream::from(OwnedFd::from(input)), reply)
    }
}

impl Drop for BootstrapReturn {
    fn drop(&mut self) {
        if self.0.is_some() {
            let _ = writeln!(
                io::stderr().lock(),
                "{:?}",
                BootstrapDiagnostic::ReplyDropped
            );
        }
    }
}

#[derive(Debug)]
enum BootstrapDiagnostic {
    ReplyNotSent,
    ReplyDropped,
}
