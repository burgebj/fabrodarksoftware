//! Decoder for Bedrock's `application/vnd.amazon.eventstream` streaming
//! responses.
//!
//! Bedrock wraps each streaming chunk in a binary event-stream frame whose
//! payload is `{"bytes": "<base64>"}`; the decoded base64 is the same Anthropic
//! SSE event JSON (`message_start`, `content_block_delta`, ...) the direct
//! Anthropic API emits. This decoder turns received bytes into those inner
//! event JSON values, which the shared `StreamAccumulator` then consumes.

use aws_smithy_eventstream::frame::{DecodedFrame, MessageFrameDecoder};
use aws_smithy_types::event_stream::Message;
use aws_smithy_types::str_bytes::StrBytes;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::BytesMut;

use crate::error::Error;

/// Incremental decoder over event-stream bytes.
pub(crate) struct FrameDecoder {
    inner:  MessageFrameDecoder,
    buffer: BytesMut,
}

impl FrameDecoder {
    pub(crate) fn new() -> Self {
        Self {
            inner:  MessageFrameDecoder::new(),
            buffer: BytesMut::new(),
        }
    }

    /// Feed newly received bytes and return any complete inner Anthropic event
    /// JSON values decoded from them. Bedrock exception frames are surfaced as
    /// errors.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<Vec<serde_json::Value>, Error> {
        self.buffer.extend_from_slice(bytes);
        let mut events = Vec::new();
        loop {
            // `decode_frame` advances `self.buffer` and retains partial-frame
            // state internally, so repeated calls over a growing buffer work.
            let frame = self.inner.decode_frame(&mut self.buffer).map_err(|e| {
                Error::stream_error(
                    format!("bedrock event-stream decode: {e}"),
                    std::io::Error::other(e.to_string()),
                )
            })?;
            match frame {
                DecodedFrame::Complete(message) => {
                    if let Some(event) = Self::message_to_event(&message)? {
                        events.push(event);
                    }
                }
                DecodedFrame::Incomplete => break,
            }
        }
        Ok(events)
    }

    /// Convert one event-stream message into its inner Anthropic event JSON.
    ///
    /// `chunk` messages carry `{"bytes": "<base64>"}`; `exception` messages are
    /// turned into errors.
    fn message_to_event(message: &Message) -> Result<Option<serde_json::Value>, Error> {
        if header_str(message, ":message-type") == Some("exception")
            || header_str(message, ":event-type") == Some("exception")
        {
            let body = String::from_utf8_lossy(message.payload());
            return Err(Error::stream_error(
                format!("bedrock stream exception: {body}"),
                std::io::Error::other("bedrock event-stream exception frame"),
            ));
        }

        let wrapper: serde_json::Value = serde_json::from_slice(message.payload())
            .map_err(|e| Error::stream_error(format!("bedrock chunk wrapper: {e}"), e))?;
        let Some(b64) = wrapper.get("bytes").and_then(serde_json::Value::as_str) else {
            return Ok(None);
        };
        let raw = BASE64.decode(b64).map_err(|e| {
            Error::stream_error(
                format!("bedrock chunk base64: {e}"),
                std::io::Error::other(e.to_string()),
            )
        })?;
        let event: serde_json::Value = serde_json::from_slice(&raw)
            .map_err(|e| Error::stream_error(format!("bedrock inner event json: {e}"), e))?;
        Ok(Some(event))
    }
}

/// Read a string-valued event-stream header by name.
fn header_str<'a>(message: &'a Message, name: &str) -> Option<&'a str> {
    message
        .headers()
        .iter()
        .find(|header| header.name().as_str() == name)
        .and_then(|header| header.value().as_string().ok())
        .map(StrBytes::as_str)
}

#[cfg(test)]
pub(crate) mod tests {
    use aws_smithy_eventstream::frame::write_message_to;
    use aws_smithy_types::event_stream::{Header, HeaderValue, Message};

    use super::*;

    /// Build a Bedrock `chunk` event-stream frame whose payload wraps the given
    /// inner Anthropic event JSON.
    fn encode_chunk_frame(inner_event_json: &str) -> Vec<u8> {
        let wrapper = serde_json::json!({
            "bytes": BASE64.encode(inner_event_json.as_bytes()),
        });
        let message = Message::new(serde_json::to_vec(&wrapper).unwrap())
            .add_header(Header::new(
                ":message-type",
                HeaderValue::String("event".into()),
            ))
            .add_header(Header::new(
                ":event-type",
                HeaderValue::String("chunk".into()),
            ))
            .add_header(Header::new(
                ":content-type",
                HeaderValue::String("application/json".into()),
            ));
        let mut buf = Vec::new();
        write_message_to(&message, &mut buf).unwrap();
        buf
    }

    pub(crate) fn build_stream_body(inner_events: &[&str]) -> Vec<u8> {
        let mut body = Vec::new();
        for event in inner_events {
            body.extend_from_slice(&encode_chunk_frame(event));
        }
        body
    }

    #[test]
    fn decodes_chunk_frame_to_inner_event() {
        let inner =
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}"#;
        let frame = encode_chunk_frame(inner);
        let mut decoder = FrameDecoder::new();
        let events = decoder.push(&frame).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["type"], "content_block_delta");
        assert_eq!(events[0]["delta"]["text"], "hi");
    }

    #[test]
    fn reassembles_frame_split_across_pushes() {
        let inner = r#"{"type":"message_stop"}"#;
        let frame = encode_chunk_frame(inner);
        let split = frame.len() / 2;
        let mut decoder = FrameDecoder::new();
        assert!(decoder.push(&frame[..split]).unwrap().is_empty());
        let events = decoder.push(&frame[split..]).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["type"], "message_stop");
    }
}
