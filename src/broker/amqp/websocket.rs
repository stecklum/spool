//! AMQP 1.0 WebSocket binding on the data listener. The HTTP upgrade grants
//! no broker access. The same ntex SASL handshake runs over both transports.
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{
        ConnectInfo, State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code},
    },
    http::{HeaderMap, StatusCode, Uri, Version, header},
    response::Response,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use ntex_io::IoBoxed;
use ntex_service::cfg::SharedCfg;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{mpsc, oneshot},
    time::timeout,
};

use super::{
    MAX_FRAME_SIZE, MAX_MESSAGE_SIZE,
    transport::{Incoming, Limits, Reservation},
};

const MAX_BINARY: usize = MAX_MESSAGE_SIZE as usize + MAX_FRAME_SIZE as usize;
const SASL_HEADER: &[u8; 8] = b"AMQP\x03\x01\0\0";
const AMQP_HEADER: &[u8; 8] = b"AMQP\0\x01\0\0";

#[derive(Clone)]
struct Endpoint {
    proxies: Arc<[IpAddr]>,
    limits: Limits,
    sender: mpsc::Sender<(Incoming, Reservation)>,
}

pub(super) fn routes(
    proxies: &[IpAddr],
    limits: Limits,
    sender: mpsc::Sender<(Incoming, Reservation)>,
) -> Router {
    tracing::info!(path = "/amqp", "AMQP WebSocket endpoint enabled");
    Router::new()
        .route("/amqp", get(upgrade))
        .with_state(Endpoint {
            proxies: proxies.iter().map(IpAddr::to_canonical).collect(),
            limits,
            sender,
        })
}

fn trusted_request(proxies: &[IpAddr], peer: IpAddr, headers: &HeaderMap) -> bool {
    let mut proto = headers.get_all("x-forwarded-proto").iter();
    proxies.contains(&peer.to_canonical())
        && proto.next().is_some_and(|value| value == "https")
        && proto.next().is_none()
        && !headers.contains_key(header::ORIGIN)
}

async fn upgrade(
    State(endpoint): State<Endpoint>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    uri: Uri,
    version: Version,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    if !trusted_request(&endpoint.proxies, peer.ip(), &headers) {
        return Err(StatusCode::FORBIDDEN);
    }
    let ws = ws.protocols(["amqp"]);
    let mut keys = headers.get_all(header::SEC_WEBSOCKET_KEY).iter();
    if ws.selected_protocol().is_none()
        || uri.query().is_some()
        || version != Version::HTTP_11
        || !keys.next().is_some_and(|key| {
            key.len() == 24 && STANDARD.decode(key).is_ok_and(|bytes| bytes.len() == 16)
        })
        || keys.next().is_some()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let slots = endpoint
        .limits
        .reserve()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let (send, receive) = oneshot::channel();
    endpoint
        .sender
        .try_send((Incoming::WebSocket(receive), slots))
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(ws
        .read_buffer_size(8192)
        .write_buffer_size(8192)
        .max_write_buffer_size(MAX_BINARY + 16 * 1024)
        .max_frame_size(MAX_BINARY)
        .max_message_size(MAX_BINARY)
        .on_upgrade(move |socket| async move {
            let _ = send.send(socket);
        }))
}

pub(super) struct Bridge {
    socket: WebSocket,
    stream: UnixStream,
}

impl Bridge {
    pub fn new(socket: WebSocket, config: SharedCfg) -> io::Result<(IoBoxed, Self)> {
        // ntex owns the stream on its local runtime. This bounded, anonymous
        // socket pair propagates backpressure without a TCP port or relay tasks.
        let (engine, stream) = std::os::unix::net::UnixStream::pair()?;
        engine.set_nonblocking(true)?;
        stream.set_nonblocking(true)?;
        let io = ntex_net::from_unix_stream(engine, config)?;
        Ok((
            IoBoxed::from(io),
            Self {
                socket,
                stream: UnixStream::from_std(stream)?,
            },
        ))
    }
}

pub(super) async fn pump(bridge: Option<Bridge>) {
    let Some(Bridge { socket, mut stream }) = bridge else {
        return std::future::pending().await;
    };
    let (mut output, input) = socket.split();
    let (reader, writer) = stream.split();
    let code = tokio::select! {
        result = from_websocket(input, writer) => result.err().unwrap_or(close_code::NORMAL),
        result = to_websocket(&mut output, reader) => result,
    };
    let _ = timeout(Duration::from_millis(250), async {
        if code == close_code::NORMAL {
            // Also flush the automatic reply if the peer initiated Close.
            output.close().await
        } else {
            output
                .send(Message::Close(Some(CloseFrame {
                    code,
                    reason: "".into(),
                })))
                .await
        }
    })
    .await;
}

async fn binary(input: &mut SplitStream<WebSocket>) -> Result<Bytes, u16> {
    loop {
        match input.next().await {
            Some(Ok(Message::Binary(bytes))) => return Ok(bytes),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            Some(Ok(Message::Text(_))) => return Err(close_code::UNSUPPORTED),
            Some(Err(_)) => return Err(close_code::PROTOCOL),
            Some(Ok(Message::Close(_))) | None => return Err(close_code::NORMAL),
        }
    }
}

// PLAIN has a single SASL Init frame between protocol headers. Its length
// identifies the boundary even when Init spans several WebSocket messages.
async fn sasl_init(input: &mut SplitStream<WebSocket>) -> Result<Vec<u8>, u16> {
    let mut frame = Vec::new();
    loop {
        let bytes = binary(input).await?;
        if frame.len() + bytes.len() > MAX_FRAME_SIZE as usize {
            return Err(close_code::SIZE);
        }
        frame.extend_from_slice(&bytes);
        let Some(prefix) = frame.first_chunk() else {
            continue;
        };
        let size = u32::from_be_bytes(*prefix);
        if !(8..=MAX_FRAME_SIZE).contains(&size) || frame.len() > size as usize {
            return Err(close_code::PROTOCOL);
        }
        if frame.len() == size as usize {
            return Ok(frame);
        }
    }
}

async fn from_websocket(
    mut input: SplitStream<WebSocket>,
    mut writer: tokio::net::unix::WriteHalf<'_>,
) -> Result<(), u16> {
    // The binding requires each protocol header in its own binary message.
    for header in [SASL_HEADER, AMQP_HEADER] {
        if binary(&mut input).await?.as_ref() != header {
            return Err(close_code::PROTOCOL);
        }
        writer
            .write_all(header)
            .await
            .map_err(|_| close_code::NORMAL)?;
        if header == SASL_HEADER {
            let init = sasl_init(&mut input).await?;
            writer
                .write_all(&init)
                .await
                .map_err(|_| close_code::NORMAL)?;
        }
    }
    // Ordinary AMQP frames may be split or coalesced without re-framing.
    loop {
        let bytes = binary(&mut input).await?;
        writer
            .write_all(&bytes)
            .await
            .map_err(|_| close_code::NORMAL)?;
    }
}

async fn to_websocket(
    output: &mut SplitSink<WebSocket, Message>,
    mut reader: tokio::net::unix::ReadHalf<'_>,
) -> u16 {
    loop {
        let mut frame = vec![0; 8];
        if reader.read_exact(&mut frame).await.is_err() {
            return close_code::NORMAL;
        }
        if !frame.starts_with(b"AMQP") {
            let size = u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize;
            if !(8..=MAX_BINARY).contains(&size) {
                return close_code::PROTOCOL;
            }
            frame.resize(size, 0);
            if reader.read_exact(&mut frame[8..]).await.is_err() {
                return close_code::PROTOCOL;
            }
        }
        if output.send(Message::Binary(frame.into())).await.is_err() {
            return close_code::NORMAL;
        }
    }
}

#[cfg(test)]
#[test]
fn upgrades_require_a_trusted_peer_and_unambiguous_tls_signal() {
    let peer = IpAddr::from([127, 0, 0, 1]);
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", "127.0.0.1".parse().unwrap());
    assert!(!trusted_request(&[peer], peer, &headers));
    for proto in ["http", "https,http", "https, https"] {
        headers.insert("x-forwarded-proto", proto.parse().unwrap());
        assert!(!trusted_request(&[peer], peer, &headers));
    }
    headers.insert("x-forwarded-proto", "https".parse().unwrap());
    assert!(trusted_request(&[peer], peer, &headers));
    assert!(!trusted_request(
        &[peer],
        IpAddr::from([192, 0, 2, 1]),
        &headers
    ));
    headers.append("x-forwarded-proto", "https".parse().unwrap());
    assert!(!trusted_request(&[peer], peer, &headers));
    headers.insert("x-forwarded-proto", "https".parse().unwrap());
    headers.insert(header::ORIGIN, "https://example.test".parse().unwrap());
    assert!(!trusted_request(&[peer], peer, &headers));
}
