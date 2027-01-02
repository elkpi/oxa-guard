#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

#[derive(Debug, Clone)]
pub struct CapturedRequest {
    pub method: String,
    pub target: String,
    pub headers: BTreeMap<String, String>,
}

impl CapturedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }
}

pub async fn spawn_handshake_server(
    status: u16,
    response_headers: Vec<(&'static str, &'static str)>,
) -> (
    SocketAddr,
    oneshot::Receiver<CapturedRequest>,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            if read == 0 {
                return;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
            if buffer.len() > 64 * 1024 {
                return;
            }
        }
        let head_end = buffer
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .unwrap();
        let text = String::from_utf8_lossy(&buffer[..head_end]);
        let mut lines = text.split("\r\n");
        let request_line = lines.next().unwrap_or_default();
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let target = parts.next().unwrap_or_default().to_string();
        let mut headers = BTreeMap::new();
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                let key = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                headers
                    .entry(key)
                    .and_modify(|existing: &mut String| {
                        existing.push_str(", ");
                        existing.push_str(&value);
                    })
                    .or_insert(value);
            }
        }
        let captured = CapturedRequest {
            method,
            target,
            headers,
        };
        let _ = tx.send(captured);
        if status == 101 {
            let key = buffer
                .windows(b"Sec-WebSocket-Key:".len())
                .position(|window| window.eq_ignore_ascii_case(b"Sec-WebSocket-Key:"))
                .map(|start| {
                    let line_start = start;
                    let rest = &buffer[line_start..];
                    let line_end = rest
                        .windows(2)
                        .position(|window| window == b"\r\n")
                        .unwrap_or(rest.len());
                    let line = String::from_utf8_lossy(&rest[..line_end]);
                    line.split_once(':')
                        .map(|(_, value)| value.trim().to_string())
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            let accept = websocket_accept(&key);
            let mut response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n"
            );
            for (name, value) in response_headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
            let mut byte = [0_u8; 1];
            let _ = tokio::time::timeout(Duration::from_millis(500), stream.read(&mut byte)).await;
        } else {
            let body = b"{\"error\":{\"message\":\"scripted\"}}";
            let mut response = format!(
                "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            for (name, value) in response_headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
            stream.flush().await.unwrap();
        }
    });
    (addr, rx, task)
}

fn websocket_accept(key: &str) -> String {
    let mut input = Vec::from(key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    let digest = sha1(&input);
    base64_encode(&digest)
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x67452301;
    let mut h1: u32 = 0xEFCDAB89;
    let mut h2: u32 = 0x98BADCFE;
    let mut h3: u32 = 0x10325476;
    let mut h4: u32 = 0xC3D2E1F0;
    let bit_len = (data.len() as u64) * 8;
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in message.as_chunks::<64>().0 {
        let mut words = [0_u32; 80];
        for (index, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            words[index] = u32::from_be_bytes(*word);
        }
        for index in 16..80 {
            words[index] =
                (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                    .rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (index, word) in words.iter().enumerate() {
            let (f, k) = match index {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    let mut output = [0_u8; 20];
    output[..4].copy_from_slice(&h0.to_be_bytes());
    output[4..8].copy_from_slice(&h1.to_be_bytes());
    output[8..12].copy_from_slice(&h2.to_be_bytes());
    output[12..16].copy_from_slice(&h3.to_be_bytes());
    output[16..20].copy_from_slice(&h4.to_be_bytes());
    output
}

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::new();
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let value = (b0 << 16) | (b1 << 8) | b2;
        output.push(TABLE[((value >> 18) & 0x3F) as usize] as char);
        output.push(TABLE[((value >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            output.push(TABLE[((value >> 6) & 0x3F) as usize] as char);
        } else {
            output.push('=');
        }
        if chunk.len() > 2 {
            output.push(TABLE[(value & 0x3F) as usize] as char);
        } else {
            output.push('=');
        }
    }
    output
}

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use oxa_guard::websocket::{WsConnectionError, WsMessage, WsPeer};
use tokio::sync::{Semaphore, mpsc};

pub struct ScriptedPeer {
    incoming: mpsc::Receiver<Result<Option<WsMessage>, WsConnectionError>>,
    outgoing: mpsc::Sender<WsMessage>,
    recv_count: Arc<AtomicUsize>,
    send_attempts: Arc<AtomicUsize>,
    send_gate: Option<Arc<Semaphore>>,
}

pub struct ScriptedPeerHandle {
    pub to_peer: mpsc::Sender<Result<Option<WsMessage>, WsConnectionError>>,
    pub from_peer: mpsc::Receiver<WsMessage>,
    recv_count: Arc<AtomicUsize>,
    send_attempts: Arc<AtomicUsize>,
}

impl ScriptedPeerHandle {
    pub async fn push(&self, message: WsMessage) {
        self.to_peer.send(Ok(Some(message))).await.unwrap();
    }

    pub async fn eof(&self) {
        self.to_peer.send(Ok(None)).await.unwrap();
    }

    pub async fn next(&mut self) -> Option<WsMessage> {
        self.from_peer.recv().await
    }

    pub fn recv_count(&self) -> usize {
        self.recv_count.load(Ordering::SeqCst)
    }

    pub fn send_attempts(&self) -> usize {
        self.send_attempts.load(Ordering::SeqCst)
    }
}

pub fn scripted_peer(capacity: usize) -> (ScriptedPeer, ScriptedPeerHandle) {
    let (peer, handle, _) = scripted_peer_with_gate(capacity, None);
    (peer, handle)
}

pub fn scripted_peer_gated(
    capacity: usize,
    permits: usize,
) -> (ScriptedPeer, ScriptedPeerHandle, Arc<Semaphore>) {
    let gate = Arc::new(Semaphore::new(permits));
    let (peer, handle, gate) = scripted_peer_with_gate(capacity, Some(gate));
    (peer, handle, gate.unwrap())
}

fn scripted_peer_with_gate(
    capacity: usize,
    send_gate: Option<Arc<Semaphore>>,
) -> (ScriptedPeer, ScriptedPeerHandle, Option<Arc<Semaphore>>) {
    let (to_peer_tx, to_peer_rx) = mpsc::channel(capacity.max(1));
    let (from_peer_tx, from_peer_rx) = mpsc::channel(capacity.max(1));
    let recv_count = Arc::new(AtomicUsize::new(0));
    let send_attempts = Arc::new(AtomicUsize::new(0));
    (
        ScriptedPeer {
            incoming: to_peer_rx,
            outgoing: from_peer_tx,
            recv_count: Arc::clone(&recv_count),
            send_attempts: Arc::clone(&send_attempts),
            send_gate: send_gate.clone(),
        },
        ScriptedPeerHandle {
            to_peer: to_peer_tx,
            from_peer: from_peer_rx,
            recv_count,
            send_attempts,
        },
        send_gate,
    )
}

impl WsPeer for ScriptedPeer {
    async fn recv(&mut self) -> Result<Option<WsMessage>, WsConnectionError> {
        let result = self.incoming.recv().await.unwrap_or(Ok(None));
        if matches!(result, Ok(Some(_))) {
            self.recv_count.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    async fn send(&mut self, message: WsMessage) -> Result<(), WsConnectionError> {
        self.send_attempts.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.send_gate {
            let permit = gate
                .acquire()
                .await
                .map_err(|_| WsConnectionError::Transport("send gate closed".to_string()))?;
            permit.forget();
        }
        self.outgoing
            .send(message)
            .await
            .map_err(|_| WsConnectionError::Transport("scripted peer closed".to_string()))
    }
}

pub fn text_message(value: serde_json::Value) -> WsMessage {
    WsMessage::Text(Bytes::from(serde_json::to_vec(&value).unwrap()))
}

pub async fn spawn_fragmented_ws_server(fragments: Vec<Vec<u8>>) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            if read == 0 {
                return;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let text = String::from_utf8_lossy(&buffer);
        let key = text
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| value.trim().to_string())
            })
            .unwrap_or_default();
        let accept = websocket_accept(&key);
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        let count = fragments.len();
        for (index, fragment) in fragments.into_iter().enumerate() {
            let first = index == 0;
            let last = index + 1 == count;
            let opcode = if first { 1 } else { 0 };
            stream
                .write_all(&server_frame(opcode, last, &fragment))
                .await
                .unwrap();
        }
        stream.flush().await.unwrap();
        let mut byte = [0_u8; 1];
        let _ = tokio::time::timeout(Duration::from_millis(500), stream.read(&mut byte)).await;
    });
    (addr, task)
}

fn server_frame(opcode: u8, fin: bool, payload: &[u8]) -> Vec<u8> {
    let first = (if fin { 0x80 } else { 0 }) | opcode;
    let mut output = Vec::new();
    output.push(first);
    let length = payload.len();
    if length < 126 {
        output.push(length as u8);
    } else if length < 65_536 {
        output.push(126);
        output.extend_from_slice(&(length as u16).to_be_bytes());
    } else {
        output.push(127);
        output.extend_from_slice(&(length as u64).to_be_bytes());
    }
    output.extend_from_slice(payload);
    output
}

pub async fn recv_timeout(peer: &mut ScriptedPeerHandle) -> WsMessage {
    tokio::time::timeout(std::time::Duration::from_secs(2), peer.next())
        .await
        .expect("timed out waiting for message")
        .expect("scripted peer outgoing closed")
}

pub fn text_json(message: &WsMessage) -> serde_json::Value {
    match message {
        WsMessage::Text(bytes) => serde_json::from_slice(bytes).unwrap(),
        other => panic!("expected text message, got {other:?}"),
    }
}

pub fn close_code(message: &WsMessage) -> Option<u16> {
    match message {
        WsMessage::Close(Some(close)) => Some(close.code),
        _ => None,
    }
}
