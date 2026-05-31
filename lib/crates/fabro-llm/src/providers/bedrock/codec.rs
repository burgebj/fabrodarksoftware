//! Per-model-family codecs for the Bedrock adapter.
//!
//! Bedrock hosts multiple model families, each with its own `InvokeModel`
//! request/response wire format. A [`BedrockCodec`] encapsulates one family's
//! translation; the adapter selects a codec by model id and delegates request
//! body construction, response parsing, and streaming event handling to it.
//!
//! Today only the Anthropic family is implemented (reusing the shared Anthropic
//! wire logic). Other families return a clear error rather than emitting a
//! malformed Anthropic-shaped request.

use fabro_model::Catalog;

use crate::error::Error;
use crate::providers::{anthropic, common};
use crate::types::{
    ContentPart, FinishReason, Message, RateLimitInfo, Request, Response, Role, StreamEvent,
};

/// The model-native wire format for one Bedrock model family.
#[async_trait::async_trait]
pub(crate) trait BedrockCodec: Send + Sync {
    /// Build the `InvokeModel` request body for this family.
    async fn request_body(
        &self,
        request: &Request,
        catalog: Option<&Catalog>,
        stream: bool,
    ) -> serde_json::Value;

    /// Parse a non-streaming `InvokeModel` response body into a unified
    /// [`Response`].
    fn parse_response(
        &self,
        request: &Request,
        provider: &str,
        body: &str,
        headers: &fabro_http::HeaderMap,
    ) -> Result<Response, Error>;

    /// Build a streaming decoder for a single streaming response.
    fn stream_decoder(
        &self,
        request: &Request,
        provider: &str,
        rate_limit: Option<RateLimitInfo>,
    ) -> Box<dyn BedrockStreamDecoder>;
}

/// Stateful per-response decoder that turns decoded inner event JSON into
/// unified [`StreamEvent`]s.
pub(crate) trait BedrockStreamDecoder: Send {
    fn on_event(&mut self, event: &serde_json::Value) -> Result<Vec<StreamEvent>, Error>;
}

/// Select the codec for a resolved Bedrock model id.
///
/// Bedrock model ids and cross-region inference profiles carry the family as a
/// dotted segment, e.g. `anthropic.claude-...` or `eu.anthropic.claude-...`.
pub(crate) fn codec_for(model_id: &str) -> Result<Box<dyn BedrockCodec>, Error> {
    if model_id.split('.').any(|segment| segment == "anthropic") {
        Ok(Box::new(AnthropicCodec))
    } else {
        Err(Error::Configuration {
            message: format!(
                "bedrock model '{model_id}' is not an Anthropic-family model; the bedrock \
                 adapter currently supports only Anthropic-family models"
            ),
            source:  None,
        })
    }
}

/// Codec for Anthropic-family models on Bedrock. Reuses the shared Anthropic
/// Messages wire logic, adjusting only for Bedrock's transport differences
/// (model id in the URL, `anthropic_version` in the body).
struct AnthropicCodec;

#[async_trait::async_trait]
impl BedrockCodec for AnthropicCodec {
    async fn request_body(
        &self,
        request: &Request,
        catalog: Option<&Catalog>,
        stream: bool,
    ) -> serde_json::Value {
        let mut body = anthropic::build_anthropic_body(catalog, request, stream).await;
        // Bedrock carries the model id in the URL path and requires the API
        // version in the body rather than the `anthropic-version` header.
        if let Some(obj) = body.as_object_mut() {
            obj.remove("model");
            obj.insert(
                "anthropic_version".to_string(),
                serde_json::Value::String("bedrock-2023-05-31".to_string()),
            );
        }
        body
    }

    fn parse_response(
        &self,
        request: &Request,
        provider: &str,
        body: &str,
        headers: &fabro_http::HeaderMap,
    ) -> Result<Response, Error> {
        let api_resp: anthropic::ApiResponse = serde_json::from_str(body)
            .map_err(|e| Error::network(format!("failed to parse bedrock response: {e}"), e))?;

        let content_parts: Vec<ContentPart> = api_resp
            .content
            .iter()
            .filter_map(anthropic::parse_content_block)
            .collect();
        let content_parts = if anthropic::uses_json_schema_format(request) {
            anthropic::convert_synthetic_tool_to_text(content_parts)
        } else {
            content_parts
        };
        let finish_reason = if anthropic::uses_json_schema_format(request) {
            FinishReason::Stop
        } else {
            anthropic::map_finish_reason(api_resp.stop_reason.as_deref())
        };

        Ok(Response {
            id: api_resp.id,
            model: api_resp.model,
            provider: provider.to_string(),
            message: Message {
                role:         Role::Assistant,
                content:      content_parts,
                name:         None,
                tool_call_id: None,
            },
            finish_reason,
            usage: anthropic::token_counts_from_api_usage(&api_resp.usage),
            raw: serde_json::from_str(body).ok(),
            warnings: vec![],
            rate_limit: common::parse_rate_limit_headers(headers),
        })
    }

    fn stream_decoder(
        &self,
        request: &Request,
        provider: &str,
        rate_limit: Option<RateLimitInfo>,
    ) -> Box<dyn BedrockStreamDecoder> {
        Box::new(AnthropicStreamDecoder {
            accumulator:      anthropic::StreamAccumulator::new(rate_limit, provider.to_string()),
            provider:         provider.to_string(),
            json_schema_mode: anthropic::uses_json_schema_format(request),
        })
    }
}

struct AnthropicStreamDecoder {
    accumulator:      anthropic::StreamAccumulator,
    provider:         String,
    json_schema_mode: bool,
}

impl BedrockStreamDecoder for AnthropicStreamDecoder {
    fn on_event(&mut self, event: &serde_json::Value) -> Result<Vec<StreamEvent>, Error> {
        let event_type = event
            .get("type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let events = anthropic::process_sse_event_for_provider(
            event_type,
            event,
            &mut self.accumulator,
            &self.provider,
        )?;
        Ok(if self.json_schema_mode {
            events
                .into_iter()
                .map(anthropic::convert_stream_event_for_json_schema)
                .collect()
        } else {
            events
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_for_dispatches_anthropic_and_rejects_others() {
        assert!(codec_for("anthropic.claude-sonnet-4-6").is_ok());
        assert!(codec_for("eu.anthropic.claude-sonnet-4-6").is_ok());
        let Err(err) = codec_for("cohere.command-r-plus") else {
            panic!("non-anthropic family should be rejected");
        };
        assert!(err.to_string().contains("Anthropic-family"));
        let Err(err) = codec_for("meta.llama3-70b") else {
            panic!("non-anthropic family should be rejected");
        };
        assert!(err.to_string().contains("not an Anthropic-family model"));
    }
}
