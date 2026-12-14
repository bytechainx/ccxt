//! [INPUT]: 依赖 tokio-tungstenite 0.24、Tokio TCP 流与 ExchangeError
//! [OUTPUT]: 提供调用方驱动的独立 WebSocket 连接与原始消息帧
//! [POS]: ws_client 的原始传输子模块，供需要自行处理协议消息的调用方使用
//! [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
//!
//! Each stream owns one socket and makes progress while the caller polls it.

use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use futures::{Sink, SinkExt, Stream};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{error::ProtocolError, Error as WsError, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use crate::ExchangeError;

/// A complete WebSocket message, a control frame, or the end of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawWsFrame {
    /// The original UTF-8 text, including whitespace and numeric spelling.
    Text(String),
    /// The original binary payload.
    Binary(Vec<u8>),
    /// A peer ping with its original payload.
    Ping(Vec<u8>),
    /// A peer pong with its original payload.
    Pong(Vec<u8>),
    /// A peer close frame.
    Close {
        /// The numeric status code, if the peer sent one.
        code: Option<u16>,
        /// The peer's reason, or an empty string for a close without a payload.
        reason: String,
    },
    /// The underlying WebSocket stream ended.
    Eof,
}

/// A caller-driven WebSocket connection with separate read and send operations.
///
/// Each connection has its own socket, including connections to the same URL.
/// The caller drives reads, writes and any keepalive policy.
///
/// On receipt of a ping, the WebSocket protocol engine returns the payload and
/// queues a matching pong. On a ready sink, [`Self::send_pong`] can immediately
/// replace that queued reply. A subsequent read or write can flush the reply,
/// including a send that first needs to drain pending writes.
/// The protocol engine also queues an acknowledgement when the peer closes.
pub struct RawWsStream {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

const _: () = {
    const fn require_send_unpin<T: Send + Unpin>() {}
    require_send_unpin::<RawWsStream>();
};

impl fmt::Debug for RawWsStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RawWsStream")
            .finish_non_exhaustive()
    }
}

impl RawWsStream {
    /// Opens a fresh connection to a `ws://` or `wss://` URL.
    ///
    /// Secure connections use the configured Rustls connector and root store.
    /// Call this from a Tokio runtime with I/O enabled.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if dialing or the WebSocket handshake fails.
    ///
    /// # Panics
    ///
    /// Tokio's TCP dialer can panic if the runtime lacks I/O support.
    pub async fn connect(url: &str) -> Result<Self, ExchangeError> {
        let (stream, _) = connect_async(url)
            .await
            .map_err(|error| network_error("connect", error))?;
        Ok(Self { stream })
    }

    /// Polls the socket directly for its next message or terminal event.
    ///
    /// A peer close is returned on the read that observes it. End of input,
    /// including a peer disconnect without a close handshake, yields [`RawWsFrame::Eof`].
    /// Ping and pong payloads are returned intact. See [`RawWsStream`] for the
    /// protocol engine's reply behavior.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` for a transport or protocol failure other than EOF.
    pub fn poll_next_frame(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<RawWsFrame, ExchangeError>> {
        let message = match ready!(Pin::new(&mut self.stream).poll_next(cx)) {
            Some(Ok(message)) => message,
            Some(Err(WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake))) | None => {
                return Poll::Ready(Ok(RawWsFrame::Eof));
            }
            Some(Err(error)) => return Poll::Ready(Err(network_error("receive", error))),
        };
        let frame = match message {
            Message::Text(text) => RawWsFrame::Text(text),
            Message::Binary(payload) => RawWsFrame::Binary(payload),
            Message::Ping(payload) => RawWsFrame::Ping(payload),
            Message::Pong(payload) => RawWsFrame::Pong(payload),
            Message::Close(Some(frame)) => RawWsFrame::Close {
                code: Some(u16::from(frame.code)),
                reason: frame.reason.into_owned(),
            },
            Message::Close(None) => RawWsFrame::Close {
                code: None,
                reason: String::new(),
            },
            Message::Frame(_) => {
                return Poll::Ready(Err(ExchangeError::new(
                    "NetworkError",
                    "websocket receive returned an unexpected internal frame",
                )));
            }
        };
        Poll::Ready(Ok(frame))
    }

    /// Waits for the next message or terminal event from [`Self::poll_next_frame`].
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if reading or decoding the WebSocket message fails.
    pub async fn next_frame(&mut self) -> Result<RawWsFrame, ExchangeError> {
        poll_fn(|cx| self.poll_next_frame(cx)).await
    }

    /// Polls for readiness to accept one outgoing message.
    ///
    /// On success, call one of the `start_send_*` methods to submit the message.
    /// This can flush previously buffered writes to make room.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if pending writes fail while waiting for readiness.
    pub fn poll_ready_send(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ExchangeError>> {
        Pin::new(&mut self.stream)
            .poll_ready(cx)
            .map_err(|error| network_error("send readiness", error))
    }

    /// Submits a text message after [`Self::poll_ready_send`] succeeds.
    ///
    /// Use [`Self::poll_flush_send`] to drive the message to the transport.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if the WebSocket sink rejects the message.
    pub fn start_send_text(&mut self, text: String) -> Result<(), ExchangeError> {
        self.start_send(Message::Text(text))
    }

    /// Submits a pong after [`Self::poll_ready_send`] succeeds.
    ///
    /// A reply to a ping should carry the same payload. Use [`Self::poll_flush_send`]
    /// to complete the write.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if the WebSocket sink rejects the message.
    pub fn start_send_pong(&mut self, payload: Vec<u8>) -> Result<(), ExchangeError> {
        self.start_send(Message::Pong(payload))
    }

    /// Submits an empty close frame after [`Self::poll_ready_send`] succeeds.
    ///
    /// Use [`Self::poll_flush_send`] to finish sending and continue reading for
    /// the peer's acknowledgement if needed.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if the WebSocket sink rejects the close frame.
    pub fn start_send_close(&mut self) -> Result<(), ExchangeError> {
        self.start_send(Message::Close(None))
    }

    /// Polls until pending writes have been flushed to the transport.
    ///
    /// This also drives protocol replies queued by a preceding read.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if flushing fails.
    pub fn poll_flush_send(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ExchangeError>> {
        Pin::new(&mut self.stream)
            .poll_flush(cx)
            .map_err(|error| network_error("flush", error))
    }

    /// Sends a text message and flushes it to the transport.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if sending or flushing the message fails.
    pub async fn send_text(&mut self, text: String) -> Result<(), ExchangeError> {
        self.stream
            .send(Message::Text(text))
            .await
            .map_err(|error| network_error("send text", error))
    }

    /// Sends an explicit pong and flushes it to the transport.
    ///
    /// Pass the ping payload back before another operation can flush the protocol
    /// reply. An explicit pong replaces a protocol pong that is still queued when
    /// the sink accepts it.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if sending or flushing the pong fails.
    pub async fn send_pong(&mut self, payload: Vec<u8>) -> Result<(), ExchangeError> {
        self.stream
            .send(Message::Pong(payload))
            .await
            .map_err(|error| network_error("send pong", error))
    }

    /// Sends and flushes a close frame, or flushes an acknowledgement to a peer close.
    ///
    /// For a locally initiated close, continue polling reads to observe the peer's
    /// acknowledgement or end of input.
    ///
    /// # Errors
    ///
    /// Returns a `NetworkError` if the close handshake cannot be started or flushed.
    pub async fn close(&mut self) -> Result<(), ExchangeError> {
        SinkExt::close(&mut self.stream)
            .await
            .map_err(|error| network_error("close", error))
    }

    fn start_send(&mut self, message: Message) -> Result<(), ExchangeError> {
        Pin::new(&mut self.stream)
            .start_send(message)
            .map_err(|error| network_error("send", error))
    }
}

fn network_error(operation: &str, error: WsError) -> ExchangeError {
    ExchangeError::new(
        "NetworkError",
        format!("websocket {operation} failed: {error}"),
    )
}
