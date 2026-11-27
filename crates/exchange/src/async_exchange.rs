//! Async access to the same Signal exchange frame format as `exchange`.

use std::future::Future;
use std::io;
use std::time::Duration;

use signal::{
    ByteViewable, FRAME_PREFIX_BYTES, Framable, FrameBody, FrameCapacity, FrameError, Signalizable,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use crate::{ExchangeError, admitted_length};

/// Async reading of the one shared Signal wire frame.
pub trait AsyncEndingFrameReading {
    /// Reads one whole frame, or `None` when the peer closes between frames.
    fn read_frame_or_end(
        &mut self,
        capacity: FrameCapacity,
    ) -> impl Future<Output = Result<Option<FrameBody>, FrameError>> + Send;
}

impl AsyncEndingFrameReading for UnixStream {
    async fn read_frame_or_end(
        &mut self,
        capacity: FrameCapacity,
    ) -> Result<Option<FrameBody>, FrameError> {
        let mut first = [0_u8; 1];
        if self.read(&mut first).await? == 0 {
            return Ok(None);
        }
        read_rest(first[0], self, capacity).await.map(Some)
    }
}

/// Async reading whose first byte may be idle, but whose partial frame is
/// bounded by one progress timeout.
pub trait AsyncIdleFrameReading {
    fn read_frame_after_idle(
        &mut self,
        progress: Duration,
        capacity: FrameCapacity,
    ) -> impl Future<Output = Result<Option<FrameBody>, FrameError>> + Send;
}

impl AsyncIdleFrameReading for UnixStream {
    async fn read_frame_after_idle(
        &mut self,
        progress: Duration,
        capacity: FrameCapacity,
    ) -> Result<Option<FrameBody>, FrameError> {
        let mut first = [0_u8; 1];
        if self.read(&mut first).await? == 0 {
            return Ok(None);
        }
        tokio::time::timeout(progress, read_rest(first[0], self, capacity))
            .await
            .map_err(|_| timed_out())?
            .map(Some)
    }
}

async fn read_rest(
    first: u8,
    input: &mut UnixStream,
    capacity: FrameCapacity,
) -> Result<FrameBody, FrameError> {
    let mut prefix = [0_u8; FRAME_PREFIX_BYTES];
    prefix[0] = first;
    input.read_exact(&mut prefix[1..]).await?;
    let length = admitted_length(prefix, capacity)?;
    let mut body = vec![0_u8; length];
    input.read_exact(&mut body).await?;
    Ok(FrameBody::from(body))
}

fn timed_out() -> FrameError {
    FrameError::Io(io::Error::new(
        io::ErrorKind::TimedOut,
        "exchange frame progress deadline elapsed",
    ))
}

/// Async writing of the same Signal frame as [`crate::ValueWriting`].
pub trait AsyncFrameWriting {
    fn write_frame(
        &mut self,
        body: &FrameBody,
        timeout: Duration,
        capacity: FrameCapacity,
    ) -> impl Future<Output = Result<(), FrameError>> + Send;
}

impl AsyncFrameWriting for UnixStream {
    async fn write_frame(
        &mut self,
        body: &FrameBody,
        timeout: Duration,
        capacity: FrameCapacity,
    ) -> Result<(), FrameError> {
        let bytes = body.framed(capacity)?;
        tokio::time::timeout(timeout, async {
            self.write_all(&bytes).await?;
            self.flush().await
        })
        .await
        .map_err(|_| timed_out())??;
        Ok(())
    }
}

/// Async writing of the same Signal frame as [`crate::ValueWriting`].
pub trait AsyncValueWriting {
    fn write_value<T: Signalizable + Sync>(
        &mut self,
        value: &T,
        timeout: Duration,
        capacity: FrameCapacity,
    ) -> impl Future<Output = Result<(), ExchangeError>> + Send;
}

impl AsyncValueWriting for UnixStream {
    async fn write_value<T: Signalizable + Sync>(
        &mut self,
        value: &T,
        timeout: Duration,
        capacity: FrameCapacity,
    ) -> Result<(), ExchangeError> {
        let signal = value
            .signalize()
            .map_err(|error| ExchangeError::Archive(format!("{error:?}")))?;
        self.write_frame(&FrameBody::from(signal.bytes().to_vec()), timeout, capacity)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::os::unix::net::UnixStream as StdUnixStream;

    use signal::{FrameBody, FrameCapacity, FrameError, FrameReading};

    use super::{AsyncEndingFrameReading, AsyncFrameWriting};

    fn asynchronous(stream: StdUnixStream) -> tokio::net::UnixStream {
        stream.set_nonblocking(true).expect("nonblocking stream");
        tokio::net::UnixStream::from_std(stream).expect("Tokio stream")
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .expect("runtime")
    }

    #[test]
    fn sync_and_async_read_the_same_fragmented_signal_frame() {
        let (mut sync_writer, async_reader) = StdUnixStream::pair().expect("socket pair");
        let body = FrameBody::from(b"shared-frame".to_vec());
        sync_writer
            .write_all(&12_u32.to_be_bytes())
            .expect("prefix");
        sync_writer.write_all(b"shared-").expect("first fragment");
        sync_writer.write_all(b"frame").expect("second fragment");
        runtime().block_on(async {
            let mut async_reader = asynchronous(async_reader);
            assert_eq!(
                async_reader
                    .read_frame_or_end(FrameCapacity::from(64))
                    .await
                    .expect("async frame"),
                Some(body)
            );
        });
    }

    #[test]
    fn async_and_sync_write_the_same_signal_frame() {
        let (sync_reader, async_writer) = StdUnixStream::pair().expect("socket pair");
        let body = FrameBody::from(b"same-wire".to_vec());
        runtime().block_on(async {
            let mut async_writer = asynchronous(async_writer);
            AsyncFrameWriting::write_frame(
                &mut async_writer,
                &body,
                std::time::Duration::from_secs(1),
                FrameCapacity::from(64),
            )
            .await
            .expect("async write");
        });
        let mut sync_reader = sync_reader;
        assert_eq!(
            sync_reader
                .read_frame(FrameCapacity::from(64))
                .expect("sync frame"),
            body
        );
    }

    #[test]
    fn async_refuses_a_sync_malformed_length_before_its_body() {
        let (mut sync_writer, async_reader) = StdUnixStream::pair().expect("socket pair");
        sync_writer
            .write_all(&65_u32.to_be_bytes())
            .expect("prefix");
        runtime().block_on(async {
            let mut async_reader = asynchronous(async_reader);
            assert!(matches!(
                async_reader
                    .read_frame_or_end(FrameCapacity::from(64))
                    .await,
                Err(FrameError::BodyTooLarge {
                    found: 65,
                    capacity: 64
                })
            ));
        });
    }
}
