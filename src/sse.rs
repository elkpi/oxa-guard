use bytes::BytesMut;
use oxa_sse::Frame;

/// Incremental SSE frame parser for async response bodies.
///
/// `oxa-sse::Decoder` is a synchronous `Read` adapter; this type provides the
/// equivalent framing on chunks delivered by the HTTP client.
#[derive(Default)]
pub struct SseParser {
    buffer: BytesMut,
    max_frame_bytes: Option<usize>,
    overflowed: bool,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_frame_bytes(mut self, limit: usize) -> Self {
        self.max_frame_bytes = Some(limit);
        self
    }

    pub fn is_overflowed(&self) -> bool {
        self.overflowed
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<Frame> {
        if self.overflowed {
            return Vec::new();
        }
        self.buffer.extend_from_slice(chunk);
        let mut frames = Vec::new();
        while let Some((end, separator_len)) = find_boundary(&self.buffer) {
            let raw_len = end + separator_len;
            let block = self.buffer.split_to(raw_len);
            if self.max_frame_bytes.is_some_and(|limit| raw_len > limit) {
                self.buffer.clear();
                self.overflowed = true;
                return Vec::new();
            }
            let block = &block[..block.len() - separator_len];
            if let Some(frame) = parse_block(block) {
                frames.push(frame);
            }
        }
        if self
            .max_frame_bytes
            .is_some_and(|limit| self.buffer.len() > limit)
        {
            self.buffer.clear();
            self.overflowed = true;
            return Vec::new();
        }
        frames
    }

    pub fn finish(&mut self) -> Option<Frame> {
        if self.buffer.is_empty() {
            return None;
        }
        let block = std::mem::take(&mut self.buffer);
        parse_block(&block)
    }
}

pub fn encode_frame(frame: &Frame) -> Vec<u8> {
    let mut output = Vec::new();
    oxa_sse::encode(&mut output, frame).expect("writing to Vec cannot fail");
    output
}

fn find_boundary(buffer: &[u8]) -> Option<(usize, usize)> {
    let lf = find_subslice(buffer, b"\n\n").map(|index| (index, 2));
    let crlf = find_subslice(buffer, b"\r\n\r\n").map(|index| (index, 4));
    match (lf, crlf) {
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
        (Some(found), None) | (None, Some(found)) => Some(found),
        (None, None) => None,
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn parse_block(block: &[u8]) -> Option<Frame> {
    let text = std::str::from_utf8(block).ok()?;
    let mut event = String::new();
    let mut data = Vec::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(value) = line.strip_prefix("event:") {
            event = value.trim_start().to_string();
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push(value.trim_start().to_string());
        }
    }
    if event.is_empty() && data.is_empty() {
        return None;
    }
    Some(Frame::new(event, data.join("\n").into_bytes()))
}
