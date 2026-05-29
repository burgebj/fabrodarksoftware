# AWS Bedrock adapter — design

- **Date**: 2026-05-29
- **Issue**: [fabro-sh/fabro#305](https://github.com/fabro-sh/fabro/issues/305) — "AWS Bedrock and vendor API token support"
- **Status**: Approved for implementation planning
- **Author**: Ryan Neal

## Summary

Add a native `bedrock` adapter to `fabro-llm` so Anthropic-family models hosted on
Amazon Bedrock can be used directly, without an OpenAI-compatible translation proxy.
The adapter speaks Bedrock's `InvokeModel` / `InvokeModelWithResponseStream` API with
native Anthropic Messages payloads, and supports two authentication modes:

1. **`aws_sigv4`** (default) — SigV4 request signing using the standard AWS credential
   chain (environment, IRSA, EC2/ECS instance profile, SSO, assume-role). This is the
   primary deployment target: Fabro running on EKS/EC2 with an IAM role granting Bedrock
   access, never handling static long-lived secrets.
2. **`bedrock_api_key`** — long-lived Bedrock API key sent as an `Authorization: Bearer`
   header, no signing. A simpler fallback for local/dev or non-role environments.

Both modes ship in the same PR. The maintainer thread (#305) endorsed a native `bedrock`
adapter; this design covers both auth modes because role-based SigV4 is the actual
deployment need.

## Motivation

Enterprise and regulated teams reach frontier models exclusively through Bedrock for
compliance, data-residency, or cost-consolidation reasons. Bedrock does not expose
OpenAI-shaped endpoints, so the `openai_compatible` route requires running and securing
a translation proxy (e.g. LiteLLM); that proxy still needs the IAM role and reintroduces
a static key between Fabro and the proxy. A native adapter removes the extra hop, keeps
traffic inside the AWS environment, and lets Fabro authenticate with the same IAM role
the workload already has.

## Decisions and rationale

| Area | Decision | Rationale |
|---|---|---|
| Auth scope | SigV4 **and** Bedrock API key in the same PR | SigV4/STS is the real EKS/EC2 need; API key is a low-cost fallback worth shipping together |
| AWS dependencies | Lean official crates, transport stays on `fabro-http` | The full `aws-sdk-bedrockruntime` ships its own hyper client that bypasses fabro-http retry/middleware/redaction/`no_proxy` |
| API surface | `InvokeModel` with Anthropic payloads | Bedrock's Anthropic body and streaming events match the Anthropic Messages API, maximising reuse; Converse shares nothing with the existing adapter |
| Code reuse | Extract a shared `anthropic_wire` module | Avoids drift, and breaks up the oversized (~2959-line) `anthropic.rs` |
| Region | Provider-level, derives base URL + signing region | Fits the one-adapter-per-provider model with zero per-request plumbing |
| Auth selection | Explicit `auth.scheme` in config | Explicit and debuggable; matches the "auth scheme" concept from the maintainer thread |
| Billing | Token-based pricing using Bedrock list prices | Keeps usage/cost views working; AWS account remains the system of record |

## Architecture

### Crate-level dependencies (lean stack)

Added to `fabro-llm`:

- `aws-config` + `aws-credential-types` — build and resolve the standard credential chain.
- `aws-sigv4` — sign individual HTTP requests for service `bedrock`.
- `aws-smithy-eventstream` + `aws-smithy-types` — decode the binary event-stream frames
  returned by `InvokeModelWithResponseStream`.

Transport remains `fabro-http`, so every Bedrock request flows through the existing
retry, middleware, redaction, `no_proxy`, and timeout layers. The full
`aws-sdk-bedrockruntime` SDK is **not** used, precisely to avoid a parallel HTTP stack.

### New adapter kind and module layout

- `fabro-model/src/adapter.rs`: add `AdapterKind::Bedrock` with serde/strum string
  `"bedrock"`.
- `fabro-llm/src/adapter_registry.rs`: add a `build_bedrock` factory and a
  `AdapterKind::Bedrock` arm to `factory_for()`. The existing registry coverage test
  enforces that every `AdapterKind` has a factory.
- `fabro-llm/src/providers/bedrock.rs`: the new adapter.
- `fabro-llm/src/providers/anthropic_wire.rs`: shared, provider-agnostic Anthropic
  Messages wire logic (see below).
- `fabro-llm/src/providers/mod.rs`: register both new modules and re-export
  `BedrockAdapter`.

### `anthropic_wire` extraction

Move the following provider-agnostic logic out of `anthropic.rs` into
`anthropic_wire.rs`. All of it is pure functions over `serde_json::Value` and the unified
request/response types, and is already covered by the existing Anthropic tests.

- **Request translation**: `translate_messages`, `content_part_to_api`, `translate_tools`,
  `translate_tool_choice`, `apply_response_format`, and the prompt-cache helpers
  (`system_with_cache_control`, `apply_cache_control_to_last_tool`,
  `apply_cache_control_to_conversation_prefix`).
- **Response parsing**: `parse_content_block`, `token_counts_from_api_usage`,
  `map_finish_reason`.
- **Streaming**: `ContentBlockKind`, `StreamAccumulator`, `process_sse_event`,
  `process_sse_event_for_provider`, `stream_error_event_to_provider_error`.

`anthropic.rs` retains everything Anthropic-direct-specific: the `HttpApi` wiring, the
`x-api-key` / `anthropic-version` / `anthropic-beta` headers, the `count_tokens`
endpoint, and the SSE `LineReader`. The shared streaming accumulator is parameterised by
provider name so the `provider` field on emitted responses stays correct
(`"anthropic"` vs `"bedrock"`).

**Guardrail**: the existing Anthropic adapter tests must stay green throughout the
extraction — they are the regression net for the refactor.

### Bedrock adapter internals

```
struct Adapter {
    provider_name: String,
    region:        String,
    base_url:      String,          // https://bedrock-runtime.{region}.amazonaws.com
    auth:          BedrockAuth,
    http:          HttpApi,         // fabro-http
    catalog:       Option<Arc<Catalog>>,
}

enum BedrockAuth {
    Sigv4 { credentials: CachedAwsCredentialProvider },
    ApiKey { token: String },
}
```

**Request body**: build the Anthropic Messages body with `anthropic_wire`, then:
- remove the `model` field (Bedrock takes the model in the URL path);
- inject `anthropic_version: "bedrock-2023-05-31"`.

**Model ID**: taken from the catalog `api_id` (e.g. `anthropic.claude-sonnet-4-...`, or a
cross-region inference-profile ID such as `eu.anthropic.claude-...`).

**URL**:
- blocking: `{base_url}/model/{modelId}/invoke`
- streaming: `{base_url}/model/{modelId}/invoke-with-response-stream`

**Authentication at send time** (the body must exist before signing):
- `ApiKey` → set `Authorization: Bearer <token>`; no signing.
- `Sigv4` → resolve credentials from the cached chain, sign the fully-built request for
  service `bedrock` in the configured region, and attach the resulting `Authorization`,
  `x-amz-date`, and (for temporary credentials) `x-amz-security-token` headers.

**`complete()`**: POST to `/invoke`, parse the JSON response with the shared
`anthropic_wire` response parser.

**`stream()`**: POST to `/invoke-with-response-stream`. Decode `aws-smithy-eventstream`
frames; each `chunk` event payload is `{"bytes": "<base64>"}` whose decoded content is
the **same Anthropic SSE event JSON** (`message_start`, `content_block_delta`, …). Feed
each decoded event straight into the shared `StreamAccumulator`. Bedrock exception frames
(`throttlingException`, `modelStreamErrorException`, `validationException`,
`modelTimeoutException`, `internalServerException`) map to `ProviderErrorKind`.

**Error mapping**: AWS error shape (`__type` + `message`) combined with the HTTP status
maps to the existing `ProviderErrorKind`:
- `ThrottlingException` / HTTP 429 → `RateLimit`
- `AccessDeniedException` / HTTP 403 → `AccessDenied`
- `ResourceNotFoundException` / HTTP 404 → `NotFound`
- `ValidationException` / HTTP 400 → `InvalidRequest`
- `ModelTimeoutException`, `InternalServerException`, `ServiceUnavailableException`,
  HTTP 5xx → `Server`

**`count_input_tokens()`**: returns `None` (Bedrock `InvokeModel` has no token-count
endpoint), so the upstream estimator handles input token counts.

**`supports_tool_choice()`**: same set as Anthropic (`auto`, `none`, `required`, `named`).

### Config and wiring

- `CatalogProvider` and the corresponding settings struct gain:
  - `region: Option<String>`
  - an `auth.scheme` field backed by a new `AuthScheme` enum
    (`aws_sigv4` | `bedrock_api_key`), defaulting to `aws_sigv4` when omitted.
- `AdapterConfig` (in `adapter_registry.rs`) gains `region: Option<String>` and the
  resolved auth-scheme signal. `client.rs` threads `provider.region` and the scheme into
  the config when building the adapter.
- **`fabro-auth` stays AWS-free**: for `aws_sigv4` it only signals the scheme; the AWS
  credential chain is constructed **lazily inside the adapter** (in `initialize()` or on
  first use) and cached. `bedrock_api_key` mode flows through the normal
  credential → `Bearer` resolution that already exists.

Example operator config:

```toml
# SigV4 (role-based) — the primary path
[llm.providers.bedrock]
adapter = "bedrock"
region  = "eu-west-1"
auth.scheme = "aws_sigv4"          # default; may be omitted

# API-key fallback
[llm.providers.bedrock-key]
adapter = "bedrock"
region  = "us-east-1"

[llm.providers.bedrock-key.auth]
scheme      = "bedrock_api_key"
credentials = ["env:AWS_BEARER_TOKEN_BEDROCK", "vault:AWS_BEARER_TOKEN_BEDROCK"]

[llm.models."bedrock-claude-sonnet"]
provider     = "bedrock"
api_id       = "eu.anthropic.claude-sonnet-4-6"
display_name = "Bedrock Claude Sonnet 4.6"
family       = "anthropic"
```

Multiple signing regions are expressed as multiple provider entries
(`bedrock-us`, `bedrock-eu`). Cross-region inference still works via inference-profile
model IDs.

### Built-in catalog entries

Ship a built-in `bedrock` provider (`adapter=bedrock`, `agent_profile=anthropic`, **no
default region** so it is inert until configured) plus a small curated set of
Anthropic-on-Bedrock model entries (`family=anthropic`). `agent_profile=anthropic` is
used deliberately — the OpenAI profile does not match Bedrock-hosted Anthropic models'
request/response and tool-use semantics.

### Billing

Reuse token-based pricing with Bedrock list prices for the shipped Anthropic models, so
usage and cost views keep working. Documented as an estimate: the AWS account is the
authoritative system of record for spend.

## Security analysis

- **No hardcoded secrets**: API keys come from env/vault credential refs; SigV4
  credentials come from the AWS chain and are never logged.
- **Redaction**: add `Authorization`, `Bearer` tokens, and `x-amz-security-token` to the
  header/redaction set; never log SigV4 signing keys or request body hashes.
- **Region validation**: validate `region` against `^[a-z0-9-]+$` before using it as a
  URL host component, to prevent injection into the request URL.
- **Transport**: TLS via the existing rustls stack; IMDSv2 via `aws-config` defaults.
- **No shell interpolation** is involved, so `shell_quote()` does not apply here.

## Testing contract

- **Unit**
  - Relocated `anthropic_wire` function tests, kept green (regression net for the
    refactor).
  - Bedrock body shaping: `model` removed, `anthropic_version` injected, correct
    `/invoke` vs `/invoke-with-response-stream` URL path and model ID.
  - SigV4 signing against a known AWS test vector: fixed credentials + date produce the
    expected canonical request and `Authorization` header.
  - Event-stream decode from a captured frame fixture → inner Anthropic event →
    accumulator output.
  - Error mapping for each AWS exception type / status code.
- **Mocked HTTP** (`httpmock`) for `complete()` and `stream()`, feeding
  event-stream-framed bytes, mirroring the existing adapter test pattern.
- **Opt-in e2e**: `#[e2e_test(live("..."))]` requiring real AWS credentials and a
  Bedrock-enabled region; never run in the default profile.

## Scope boundaries (YAGNI)

**In scope**
- Anthropic-family `InvokeModel` (blocking + streaming).
- SigV4 via the full default credential chain (env, IRSA, instance profile, SSO,
  assume-role) and Bedrock API key.
- Provider-level region.
- Error mapping, redaction, built-in provider + model entries, docs.

**Out of scope (additive later)**
- Converse API.
- Non-Anthropic families (Cohere, Llama, Mistral, etc.).
- Per-model / per-stylesheet region.
- Bedrock Guardrails, automatic cross-region inference selection, CloudWatch
  integration.

## Open questions

None blocking. Curated built-in model list and exact Bedrock list prices to be finalised
during implementation against the current Bedrock model catalogue.
