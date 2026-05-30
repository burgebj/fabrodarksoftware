//! AWS Bedrock provider adapter.
//!
//! Calls Bedrock's `InvokeModel` / `InvokeModelWithResponseStream` API with
//! native Anthropic Messages payloads (built by
//! [`crate::providers::anthropic::build_anthropic_body`]). Requests are sent
//! through the shared `fabro-http` client; authentication is either a
//! long-lived Bedrock API key (bearer token) or AWS SigV4 (added in a later
//! step). Region is provider-level and derives both the base URL and the
//! signing region.

mod eventstream;
mod sigv4;

use std::sync::Arc;

use fabro_model::Catalog;
use tokio::sync::OnceCell;

use self::sigv4::Sigv4Signer;
use crate::error::{Error, error_from_status_code};
use crate::provider::{ProviderAdapter, StreamEventStream};
use crate::providers::anthropic;
use crate::providers::common::{self, send_and_read_response};
use crate::providers::http_api::HttpApi;
use crate::types::{ContentPart, FinishReason, Message, Request, Response, Role, StreamEvent};

/// AWS error responses carry their error type in the `__type` field.
const ERROR_CODE_FIELD: &str = "__type";

/// Validate an AWS region string before using it as a URL host component.
///
/// Bedrock regions are lowercase `[a-z0-9-]` (e.g. `eu-west-1`); rejecting
/// anything else prevents injecting unexpected characters into the request URL.
fn validate_region(region: &str) -> Result<(), Error> {
    let valid = !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(Error::Configuration {
            message: format!("invalid AWS region '{region}': expected lowercase [a-z0-9-]"),
            source:  None,
        })
    }
}

/// How the adapter authenticates to Bedrock.
pub(crate) enum BedrockAuth {
    /// Long-lived Bedrock API key, sent as an `Authorization: Bearer` token.
    ApiKey(String),
    /// SigV4 with an already-resolved signer.
    Sigv4(Sigv4Signer),
    /// SigV4 where credentials are resolved from the AWS default chain on first
    /// use and cached. Lets the synchronous adapter factory defer the async
    /// chain resolution to request time.
    Sigv4Lazy(OnceCell<Sigv4Signer>),
}

/// Provider adapter for Amazon Bedrock (Anthropic-family models).
pub struct Adapter {
    provider_name: String,
    region:        String,
    base_url:      String,
    auth:          BedrockAuth,
    http:          HttpApi,
    catalog:       Option<Arc<Catalog>>,
}

impl Adapter {
    fn base_url_for(region: &str) -> String {
        format!("https://bedrock-runtime.{region}.amazonaws.com")
    }

    /// Construct an adapter that authenticates with a long-lived Bedrock API
    /// key.
    pub fn new_api_key(token: impl Into<String>, region: impl Into<String>) -> Result<Self, Error> {
        let region = region.into();
        validate_region(&region)?;
        let base_url = Self::base_url_for(&region);
        Ok(Self {
            provider_name: "bedrock".to_string(),
            region,
            http: HttpApi::new_optional(None, base_url.clone()),
            base_url,
            auth: BedrockAuth::ApiKey(token.into()),
            catalog: None,
        })
    }

    /// Construct an adapter from an already-resolved SigV4 signer (used in
    /// tests and when credentials are supplied explicitly).
    pub(crate) fn new_sigv4_with_signer(
        region: impl Into<String>,
        signer: Sigv4Signer,
    ) -> Result<Self, Error> {
        Self::with_auth(region, BedrockAuth::Sigv4(signer))
    }

    /// Construct a SigV4 adapter that resolves credentials from the AWS default
    /// chain lazily, on the first request. The factory uses this so it can stay
    /// synchronous.
    pub fn new_sigv4_lazy(region: impl Into<String>) -> Result<Self, Error> {
        Self::with_auth(region, BedrockAuth::Sigv4Lazy(OnceCell::new()))
    }

    /// Construct a SigV4 adapter, resolving the AWS default credential chain
    /// immediately.
    pub async fn new_sigv4(region: impl Into<String>) -> Result<Self, Error> {
        let signer = Sigv4Signer::from_default_chain().await?;
        Self::new_sigv4_with_signer(region, signer)
    }

    fn with_auth(region: impl Into<String>, auth: BedrockAuth) -> Result<Self, Error> {
        let region = region.into();
        validate_region(&region)?;
        let base_url = Self::base_url_for(&region);
        Ok(Self {
            provider_name: "bedrock".to_string(),
            region,
            http: HttpApi::new_optional(None, base_url.clone()),
            base_url,
            auth,
            catalog: None,
        })
    }

    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.provider_name = name.into();
        self
    }

    #[must_use]
    pub fn with_catalog(mut self, catalog: Arc<Catalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Build the Bedrock endpoint URL for a model id. Streaming uses the
    /// `invoke-with-response-stream` action, blocking uses `invoke`.
    fn invoke_url(&self, model_id: &str, stream: bool) -> String {
        let action = if stream {
            "invoke-with-response-stream"
        } else {
            "invoke"
        };
        format!("{}/model/{model_id}/{action}", self.base_url)
    }

    /// Build the authenticated HTTP request for a unified request.
    async fn build_request(
        &self,
        request: &Request,
        stream: bool,
    ) -> Result<fabro_http::RequestBuilder, Error> {
        let model_id = common::api_model_id(self.catalog.as_deref(), &request.model);
        let mut body =
            anthropic::build_anthropic_body(self.catalog.as_deref(), request, stream).await;
        // Bedrock takes the model id in the URL path and requires the API
        // version in the body rather than the `anthropic-version` header.
        if let Some(obj) = body.as_object_mut() {
            obj.remove("model");
            obj.insert(
                "anthropic_version".to_string(),
                serde_json::Value::String("bedrock-2023-05-31".to_string()),
            );
        }
        let url = self.invoke_url(&model_id, stream);
        let body_bytes = serde_json::to_vec(&body).map_err(|e| Error::Configuration {
            message: format!("failed to serialize bedrock request body: {e}"),
            source:  None,
        })?;
        let req = self
            .http
            .client
            .post(&url)
            .header("content-type", "application/json");
        match &self.auth {
            BedrockAuth::ApiKey(token) => Ok(req.bearer_auth(token).body(body_bytes)),
            BedrockAuth::Sigv4(signer) => signer.sign_post(req, &self.region, &url, &body_bytes),
            BedrockAuth::Sigv4Lazy(cell) => {
                let signer = cell.get_or_try_init(Sigv4Signer::from_default_chain).await?;
                signer.sign_post(req, &self.region, &url, &body_bytes)
            }
        }
    }

    /// Parse a blocking `InvokeModel` response body into a unified `Response`.
    fn parse_response(
        &self,
        request: &Request,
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
            // The model was forced to call the synthetic tool, but from the
            // caller's perspective the request completed normally.
            FinishReason::Stop
        } else {
            anthropic::map_finish_reason(api_resp.stop_reason.as_deref())
        };

        Ok(Response {
            id: api_resp.id,
            model: api_resp.model,
            provider: self.provider_name.clone(),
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
}

/// State threaded through the streaming `unfold`: the HTTP response byte
/// stream, the event-stream frame decoder, the shared Anthropic accumulator,
/// and a queue of decoded-but-not-yet-yielded events.
struct StreamState {
    response:            fabro_http::Response,
    decoder:             eventstream::FrameDecoder,
    accumulator:         anthropic::StreamAccumulator,
    pending:             std::collections::VecDeque<StreamEvent>,
    json_schema_mode:    bool,
    provider_name:       String,
    stream_read_timeout: Option<std::time::Duration>,
    done:                bool,
}

#[async_trait::async_trait]
impl ProviderAdapter for Adapter {
    fn name(&self) -> &str {
        &self.provider_name
    }

    async fn complete(&self, request: &Request) -> Result<Response, Error> {
        self.validate_request(request)?;
        let mut req = self.build_request(request, false).await?;
        if let Some(timeout) = self.http.request_timeout {
            req = req.timeout(timeout);
        }
        // Bedrock returns standard HTTP status codes for errors (400/403/404/
        // 429/5xx), which `send_and_read_response` maps to ProviderErrorKind;
        // the `__type` field supplies the provider-specific error code.
        let (body, headers) =
            send_and_read_response(req, &self.provider_name, ERROR_CODE_FIELD).await?;
        self.parse_response(request, &body, &headers)
    }

    async fn stream(&self, request: &Request) -> Result<StreamEventStream, Error> {
        self.validate_request(request)?;
        let req = self.build_request(request, true).await?;
        let http_resp = req
            .send()
            .await
            .map_err(|e| Error::network(e.to_string(), e))?;

        let status = http_resp.status();
        if !status.is_success() {
            let retry_after = common::parse_retry_after(http_resp.headers());
            let body = http_resp
                .text()
                .await
                .map_err(|e| Error::network(e.to_string(), e))?;
            let (msg, code, raw) = common::parse_error_body(&body, ERROR_CODE_FIELD);
            return Err(error_from_status_code(
                status.as_u16(),
                msg,
                self.provider_name.clone(),
                code,
                raw,
                retry_after,
            ));
        }

        let rate_limit = common::parse_rate_limit_headers(http_resp.headers());
        let state = StreamState {
            response:            http_resp,
            decoder:             eventstream::FrameDecoder::new(),
            accumulator:         anthropic::StreamAccumulator::new(
                self.provider_name.clone(),
                rate_limit,
            ),
            pending:             std::collections::VecDeque::new(),
            json_schema_mode:    anthropic::uses_json_schema_format(request),
            provider_name:       self.provider_name.clone(),
            stream_read_timeout: self.http.stream_read_timeout,
            done:                false,
        };

        let stream = futures::stream::unfold(state, |mut state| async move {
            loop {
                // Drain already-decoded events first.
                if let Some(event) = state.pending.pop_front() {
                    let event = if state.json_schema_mode {
                        anthropic::convert_stream_event_for_json_schema(event)
                    } else {
                        event
                    };
                    return Some((Ok(event), state));
                }
                if state.done {
                    return None;
                }

                // Pull the next raw event-stream chunk.
                let chunk = match state.stream_read_timeout {
                    Some(timeout) => match tokio::time::timeout(timeout, state.response.chunk())
                        .await
                    {
                        Ok(result) => result,
                        Err(_) => {
                            return Some((
                                Err(Error::Stream {
                                    message: "bedrock stream read timed out waiting for next chunk"
                                        .to_string(),
                                    source:  None,
                                }),
                                state,
                            ));
                        }
                    },
                    None => state.response.chunk().await,
                };

                match chunk {
                    Ok(Some(bytes)) => {
                        let events = match state.decoder.push(&bytes) {
                            Ok(events) => events,
                            Err(err) => return Some((Err(err), state)),
                        };
                        for event in events {
                            let event_type = event
                                .get("type")
                                .and_then(serde_json::Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            match anthropic::process_sse_event_for_provider(
                                &event_type,
                                &event,
                                &mut state.accumulator,
                                &state.provider_name,
                            ) {
                                Ok(produced) => state.pending.extend(produced),
                                Err(err) => return Some((Err(err), state)),
                            }
                        }
                    }
                    // Stream finished: drain any remaining pending events, then end.
                    Ok(None) => state.done = true,
                    Err(e) => return Some((Err(Error::stream_error(e.to_string(), e)), state)),
                }
            }
        });

        Ok(Box::pin(stream))
    }

    fn supports_tool_choice(&self, mode: &str) -> bool {
        matches!(mode, "auto" | "none" | "required" | "named")
    }
}

#[cfg(test)]
mod tests {
    use httpmock::prelude::*;

    use super::*;
    use crate::error::ProviderErrorKind;
    use crate::types::ContentPart;

    fn make_request(model: &str) -> Request {
        Request {
            model:            model.to_string(),
            messages:         vec![Message::user("hi")],
            provider:         Some("bedrock".to_string()),
            tools:            None,
            tool_choice:      None,
            response_format:  None,
            temperature:      None,
            top_p:            None,
            max_tokens:       Some(16),
            stop_sequences:   None,
            reasoning_effort: None,
            speed:            None,
            metadata:         None,
            provider_options: None,
        }
    }

    #[test]
    fn base_url_is_derived_from_region() {
        let adapter = Adapter::new_api_key("tok", "eu-west-1").unwrap();
        assert_eq!(
            adapter.base_url,
            "https://bedrock-runtime.eu-west-1.amazonaws.com"
        );
        assert_eq!(adapter.region, "eu-west-1");
    }

    #[test]
    fn invoke_url_uses_model_id_and_action() {
        let adapter = Adapter::new_api_key("tok", "us-east-1").unwrap();
        assert_eq!(
            adapter.invoke_url("anthropic.claude-sonnet-4-6", false),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-sonnet-4-6/invoke"
        );
        assert_eq!(
            adapter.invoke_url("anthropic.claude-sonnet-4-6", true),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-sonnet-4-6/invoke-with-response-stream"
        );
    }

    #[test]
    fn rejects_invalid_region() {
        assert!(Adapter::new_api_key("tok", "eu/west").is_err());
        assert!(Adapter::new_api_key("tok", "EU-WEST-1").is_err());
        assert!(Adapter::new_api_key("tok", "").is_err());
    }

    #[tokio::test]
    async fn complete_api_key_parses_anthropic_body_response() {
        let server = MockServer::start_async().await;
        let mock = server.mock(|when, then| {
            when.method(POST)
                .path("/model/anthropic.claude-sonnet-4-6/invoke")
                .header("authorization", "Bearer test-token");
            then.status(200).json_body(serde_json::json!({
                "id": "msg_1",
                "model": "anthropic.claude-sonnet-4-6",
                "content": [{"type": "text", "text": "hello from bedrock"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 3, "output_tokens": 5}
            }));
        });

        let mut adapter = Adapter::new_api_key("test-token", "us-east-1").unwrap();
        adapter.base_url = server.base_url();

        let resp = adapter
            .complete(&make_request("anthropic.claude-sonnet-4-6"))
            .await
            .unwrap();

        mock.assert_async().await;
        assert_eq!(resp.provider, "bedrock");
        assert_eq!(resp.message.content.len(), 1);
        match &resp.message.content[0] {
            ContentPart::Text(text) => assert_eq!(text, "hello from bedrock"),
            other => panic!("expected text, got {other:?}"),
        }
        assert_eq!(resp.usage.input_tokens, 3);
        assert_eq!(resp.usage.output_tokens, 5);
        assert_eq!(resp.finish_reason, FinishReason::Stop);
    }

    #[tokio::test]
    async fn stream_emits_text_and_finish() {
        use futures::StreamExt;

        use crate::types::StreamEvent;

        let body_bytes = super::eventstream::tests::build_stream_body(&[
            r#"{"type":"message_start","message":{"id":"m","model":"anthropic.claude-sonnet-4-6","usage":{"input_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text"}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}"#,
            r#"{"type":"message_stop"}"#,
        ]);

        let server = MockServer::start_async().await;
        server.mock(|when, then| {
            when.method(POST)
                .path("/model/anthropic.claude-sonnet-4-6/invoke-with-response-stream");
            then.status(200)
                .header("content-type", "application/vnd.amazon.eventstream")
                .body(body_bytes);
        });

        let mut adapter = Adapter::new_api_key("tok", "us-east-1").unwrap();
        adapter.base_url = server.base_url();

        let mut stream = adapter
            .stream(&make_request("anthropic.claude-sonnet-4-6"))
            .await
            .unwrap();

        let mut text = String::new();
        let mut finished = false;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                StreamEvent::TextDelta { delta, .. } => text.push_str(&delta),
                StreamEvent::Finish { response, .. } => {
                    assert_eq!(response.provider, "bedrock");
                    finished = true;
                }
                _ => {}
            }
        }
        assert_eq!(text, "hi");
        assert!(finished, "stream must end with a Finish event");
    }

    #[tokio::test]
    async fn sigv4_adapter_signs_request_headers() {
        let server = MockServer::start_async().await;
        let mock = server.mock(|when, then| {
            when.method(POST)
                .path("/model/anthropic.claude-sonnet-4-6/invoke")
                .header_exists("authorization")
                .header_exists("x-amz-date");
            then.status(200).json_body(serde_json::json!({
                "id": "m",
                "model": "anthropic.claude-sonnet-4-6",
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 1, "output_tokens": 1}
            }));
        });

        // Static signer avoids needing real AWS credentials in the test.
        let signer = Sigv4Signer::from_static("AKID", "SECRET", None);
        let mut adapter = Adapter::new_sigv4_with_signer("us-east-1", signer).unwrap();
        adapter.base_url = server.base_url();

        let resp = adapter
            .complete(&make_request("anthropic.claude-sonnet-4-6"))
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(resp.provider, "bedrock");
    }

    #[tokio::test]
    async fn throttling_maps_to_rate_limit() {
        let server = MockServer::start_async().await;
        server.mock(|when, then| {
            when.method(POST)
                .path("/model/anthropic.claude-sonnet-4-6/invoke");
            then.status(429).json_body(serde_json::json!({
                "__type": "ThrottlingException",
                "message": "Too many requests"
            }));
        });

        let mut adapter = Adapter::new_api_key("tok", "us-east-1").unwrap();
        adapter.base_url = server.base_url();

        let err = adapter
            .complete(&make_request("anthropic.claude-sonnet-4-6"))
            .await
            .unwrap_err();
        match err {
            Error::Provider { kind, .. } => assert_eq!(kind, ProviderErrorKind::RateLimit),
            other => panic!("expected Provider error, got {other:?}"),
        }
    }
}
