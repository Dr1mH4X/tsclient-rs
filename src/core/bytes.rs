//! Byte stream primitives shared across transfer modules.
//!
//! Mirrors `teamspeak-js/src/core/bytes.ts` (`ByteSource`, `ByteSink`) in
//! idiomatic Rust using `bytes::Bytes` and `tokio::io::{AsyncRead, AsyncWrite}`
//! without any runtime-specific (Node.js) adapters.

use std::fmt;
use std::io::{self, Cursor, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Binary data accepted by upload helpers — mirrors `teamspeak-js/src/core/bytes.ts` `ByteSource`.
///
/// Covers both in-memory byte buffers with a known remaining length (analogous
/// to JS `Uint8Array` / `Blob`) and arbitrary asynchronous byte readers
/// (analogous to JS `ReadableStream<Uint8Array>` / `AsyncIterable<Uint8Array>`).
pub enum ByteSource {
    /// In-memory byte buffer whose remaining length is known upfront.
    Bytes(Cursor<Bytes>),
    /// Streaming asynchronous byte reader (`tokio::io::AsyncRead`).
    Stream(Pin<Box<dyn AsyncRead + Send>>),
}

impl ByteSource {
    /// Construct an empty in-memory byte source.
    pub fn empty() -> Self {
        Self::Bytes(Cursor::new(Bytes::new()))
    }

    /// Construct an in-memory byte source from any type convertible to [`Bytes`].
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::Bytes(Cursor::new(bytes.into()))
    }

    /// Copy a byte slice into an owned in-memory byte source.
    pub fn from_slice(slice: &[u8]) -> Self {
        Self::Bytes(Cursor::new(Bytes::copy_from_slice(slice)))
    }

    /// Wrap any asynchronous byte reader as a streaming [`ByteSource`].
    pub fn from_reader<R: AsyncRead + Send + 'static>(reader: R) -> Self {
        Self::Stream(Box::pin(reader))
    }

    /// Return the remaining unread byte count when known upfront (`Some` for
    /// in-memory buffers, `None` for arbitrary streams).
    pub fn known_len(&self) -> Option<u64> {
        match self {
            Self::Bytes(cursor) => {
                let total = cursor.get_ref().len() as u64;
                Some(total.saturating_sub(cursor.position()))
            }
            Self::Stream(_) => None,
        }
    }
}

impl Default for ByteSource {
    fn default() -> Self {
        Self::empty()
    }
}

impl From<Bytes> for ByteSource {
    fn from(value: Bytes) -> Self {
        Self::from_bytes(value)
    }
}

impl From<Vec<u8>> for ByteSource {
    fn from(value: Vec<u8>) -> Self {
        Self::from_bytes(value)
    }
}

impl From<&'static [u8]> for ByteSource {
    fn from(value: &'static [u8]) -> Self {
        Self::from_bytes(Bytes::from_static(value))
    }
}

impl<const N: usize> From<&'static [u8; N]> for ByteSource {
    fn from(value: &'static [u8; N]) -> Self {
        Self::from_bytes(Bytes::from_static(value))
    }
}

impl From<Box<[u8]>> for ByteSource {
    fn from(value: Box<[u8]>) -> Self {
        Self::from_bytes(Vec::from(value))
    }
}

impl fmt::Debug for ByteSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes(cursor) => f
                .debug_struct("ByteSource::Bytes")
                .field("len", &cursor.get_ref().len())
                .field("pos", &cursor.position())
                .finish(),
            Self::Stream(_) => f.write_str("ByteSource::Stream(<AsyncRead>)"),
        }
    }
}

impl AsyncRead for ByteSource {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Bytes(cursor) => Pin::new(cursor).poll_read(cx, buf),
            Self::Stream(reader) => reader.as_mut().poll_read(cx, buf),
        }
    }
}

/// Binary destination accepted by streaming download helpers — mirrors
/// `teamspeak-js/src/core/bytes.ts` `ByteSink`.
///
/// Covers both an in-memory buffer (`Vec<u8>`) and any boxed asynchronous
/// writer (`tokio::io::AsyncWrite`). Flushing a sink after a transfer leaves it
/// open so the same sink can receive multiple sequential downloads without
/// shutting down the underlying destination.
pub enum ByteSink {
    /// In-memory byte buffer that accumulates written chunks.
    Buffer(Vec<u8>),
    /// Streaming asynchronous byte writer (`tokio::io::AsyncWrite`).
    Writer(Pin<Box<dyn AsyncWrite + Send>>),
}

impl ByteSink {
    /// Construct an empty in-memory byte sink.
    pub fn buffer() -> Self {
        Self::Buffer(Vec::new())
    }

    /// Construct an in-memory byte sink pre-allocated for `capacity` bytes.
    pub fn with_capacity(capacity: usize) -> Self {
        Self::Buffer(Vec::with_capacity(capacity))
    }

    /// Construct an in-memory byte sink backed by an existing `Vec<u8>`.
    pub fn from_vec(buf: Vec<u8>) -> Self {
        Self::Buffer(buf)
    }

    /// Wrap any asynchronous byte writer as a [`ByteSink`].
    pub fn from_writer<W: AsyncWrite + Send + 'static>(writer: W) -> Self {
        Self::Writer(Box::pin(writer))
    }

    /// Borrow the accumulated bytes when backed by an in-memory buffer.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Buffer(buf) => Some(buf.as_slice()),
            Self::Writer(_) => None,
        }
    }

    /// Consume the sink and return its accumulated bytes when backed by an
    /// in-memory buffer.
    pub fn into_vec(self) -> Option<Vec<u8>> {
        match self {
            Self::Buffer(buf) => Some(buf),
            Self::Writer(_) => None,
        }
    }
}

impl Default for ByteSink {
    fn default() -> Self {
        Self::buffer()
    }
}

impl From<Vec<u8>> for ByteSink {
    fn from(value: Vec<u8>) -> Self {
        Self::Buffer(value)
    }
}

impl fmt::Debug for ByteSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Buffer(buf) => f
                .debug_struct("ByteSink::Buffer")
                .field("len", &buf.len())
                .finish(),
            Self::Writer(_) => f.write_str("ByteSink::Writer(<AsyncWrite>)"),
        }
    }
}

impl AsyncWrite for ByteSink {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Buffer(vec) => Pin::new(vec).poll_write(cx, buf),
            Self::Writer(writer) => writer.as_mut().poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Buffer(vec) => Pin::new(vec).poll_flush(cx),
            Self::Writer(writer) => writer.as_mut().poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Buffer(vec) => Pin::new(vec).poll_shutdown(cx),
            Self::Writer(writer) => writer.as_mut().poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Buffer(vec) => Pin::new(vec).poll_write_vectored(cx, bufs),
            Self::Writer(writer) => writer.as_mut().poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Buffer(vec) => vec.is_write_vectored(),
            Self::Writer(writer) => writer.is_write_vectored(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Waker;

    use parking_lot::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn assert_send_unpin_static<T: Send + Unpin + 'static>() {}

    #[test]
    fn types_satisfy_transfer_bounds() {
        assert_send_unpin_static::<ByteSource>();
        assert_send_unpin_static::<ByteSink>();
    }

    #[tokio::test]
    async fn byte_source_reads_in_memory_variants_and_tracks_known_len() {
        let mut empty = ByteSource::default();
        assert_eq!(empty.known_len(), Some(0));
        let mut out = Vec::new();
        empty.read_to_end(&mut out).await.expect("read empty");
        assert!(out.is_empty());

        let sources: Vec<ByteSource> = vec![
            ByteSource::from(Bytes::from_static(b"hello")),
            ByteSource::from(b"hello".to_vec()),
            ByteSource::from(b"hello".as_slice()),
            ByteSource::from(b"hello".to_vec().into_boxed_slice()),
            ByteSource::from_slice(b"hello"),
        ];

        for mut source in sources {
            assert_eq!(source.known_len(), Some(5));
            let mut first = [0u8; 2];
            source.read_exact(&mut first).await.expect("read prefix");
            assert_eq!(&first, b"he");
            assert_eq!(source.known_len(), Some(3));

            let mut rest = Vec::new();
            source.read_to_end(&mut rest).await.expect("read rest");
            assert_eq!(rest, b"llo");
            assert_eq!(source.known_len(), Some(0));
        }
    }

    #[tokio::test]
    async fn byte_source_streams_async_reader_and_propagates_errors() {
        let (mut writer, reader) = tokio::io::duplex(4);
        let mut source = ByteSource::from_reader(reader);
        assert_eq!(source.known_len(), None);

        let producer = tokio::spawn(async move {
            writer.write_all(b"chunk-1 ").await.expect("write 1");
            writer.write_all(b"chunk-2").await.expect("write 2");
            writer.shutdown().await.expect("shutdown");
        });

        let mut collected = Vec::new();
        source
            .read_to_end(&mut collected)
            .await
            .expect("read stream");
        producer.await.expect("producer");
        assert_eq!(collected, b"chunk-1 chunk-2");

        struct FailingReader;
        impl AsyncRead for FailingReader {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "read boom")))
            }
        }

        let mut failing = ByteSource::from_reader(FailingReader);
        let mut buf = [0u8; 8];
        let err = failing
            .read(&mut buf)
            .await
            .expect_err("failing reader must propagate error");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[derive(Default)]
    struct MockWriterState {
        chunks: Vec<Vec<u8>>,
        ready: bool,
        shutdown_called: bool,
        error: Option<io::ErrorKind>,
        waker: Option<Waker>,
    }

    struct MockWriter {
        state: Arc<Mutex<MockWriterState>>,
    }

    impl AsyncWrite for MockWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let mut state = self.state.lock();
            if let Some(kind) = state.error.take() {
                return Poll::Ready(Err(io::Error::new(kind, "mock write failure")));
            }
            if !state.ready {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            state.chunks.push(buf.to_vec());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let mut state = self.state.lock();
            if let Some(kind) = state.error.take() {
                return Poll::Ready(Err(io::Error::new(kind, "mock flush failure")));
            }
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let mut state = self.state.lock();
            state.shutdown_called = true;
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn byte_sink_writes_in_order_and_stays_open_across_sequential_flushes() {
        let mut buf_sink = ByteSink::with_capacity(8);
        buf_sink.write_all(&[1, 2]).await.expect("write 1");
        buf_sink.write_all(&[3, 4]).await.expect("write 2");
        buf_sink.flush().await.expect("flush 1");
        buf_sink.write_all(&[5, 6]).await.expect("write 3");
        buf_sink.flush().await.expect("flush 2");
        assert_eq!(buf_sink.as_bytes(), Some(&[1, 2, 3, 4, 5, 6][..]));
        assert_eq!(buf_sink.into_vec(), Some(vec![1, 2, 3, 4, 5, 6]));

        let state = Arc::new(Mutex::new(MockWriterState {
            ready: true,
            ..Default::default()
        }));
        let mut sink = ByteSink::from_writer(MockWriter {
            state: Arc::clone(&state),
        });
        assert_eq!(sink.as_bytes(), None);

        sink.write_all(&[1, 2]).await.expect("first transfer");
        sink.flush().await.expect("flush first transfer");
        assert!(!state.lock().shutdown_called);

        sink.write_all(&[3, 4]).await.expect("second transfer");
        sink.flush().await.expect("flush second transfer");
        assert!(!state.lock().shutdown_called);
        assert_eq!(state.lock().chunks, vec![vec![1, 2], vec![3, 4]]);

        sink.shutdown().await.expect("explicit shutdown");
        assert!(state.lock().shutdown_called);
        assert_eq!(sink.into_vec(), None);
    }

    #[tokio::test]
    async fn byte_sink_honors_backpressure_and_propagates_async_errors() {
        let state = Arc::new(Mutex::new(MockWriterState {
            ready: false,
            ..Default::default()
        }));
        let mut sink = ByteSink::from_writer(MockWriter {
            state: Arc::clone(&state),
        });

        let settled = Arc::new(AtomicBool::new(false));
        let settled_task = Arc::clone(&settled);
        let write_task = tokio::spawn(async move {
            sink.write_all(&[9, 8, 7]).await.expect("drained write");
            settled_task.store(true, Ordering::SeqCst);
            sink
        });

        tokio::task::yield_now().await;
        assert!(!settled.load(Ordering::SeqCst));

        // Unblock drain.
        {
            let mut guard = state.lock();
            guard.ready = true;
            if let Some(waker) = guard.waker.take() {
                waker.wake();
            }
        }
        let mut sink = write_task.await.expect("write task");
        assert!(settled.load(Ordering::SeqCst));
        assert_eq!(state.lock().chunks, vec![vec![9, 8, 7]]);

        // Backpressured write fails when an error arrives asynchronously.
        state.lock().ready = false;
        let state_err = Arc::clone(&state);
        let fail_task = tokio::spawn(async move { sink.write_all(&[1]).await });

        tokio::task::yield_now().await;
        {
            let mut guard = state_err.lock();
            guard.error = Some(io::ErrorKind::WriteZero);
            if let Some(waker) = guard.waker.take() {
                waker.wake();
            }
        }
        let err = fail_task
            .await
            .expect("fail task")
            .expect_err("must propagate async write error");
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }

    #[tokio::test]
    async fn byte_source_pipes_into_backpressured_byte_sink_and_detects_closed_sink() {
        // End-to-end streaming pipe through a tiny duplex buffer (4 bytes).
        let (sink_end, mut reader_end) = tokio::io::duplex(4);
        let mut source = ByteSource::from(vec![1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let mut sink = ByteSink::from_writer(sink_end);

        let reader = tokio::spawn(async move {
            let mut received = Vec::new();
            reader_end
                .read_to_end(&mut received)
                .await
                .expect("read piped bytes");
            received
        });

        let copied = tokio::io::copy(&mut source, &mut sink)
            .await
            .expect("copy source to sink");
        sink.shutdown().await.expect("close duplex write half");
        let received = reader.await.expect("reader task");
        assert_eq!(copied, 10);
        assert_eq!(received, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

        // Writing into a sink whose peer already closed must fail cleanly instead of hanging.
        let (closed_write, closed_read) = tokio::io::duplex(4);
        drop(closed_read);
        let mut closed_sink = ByteSink::from_writer(closed_write);
        let err = closed_sink
            .write_all(&[1, 2, 3])
            .await
            .expect_err("closed sink must fail");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }
}
