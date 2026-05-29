//! Provider-agnostic Anthropic Messages API wire format.
//!
//! Translation between fabro's unified request/response types and the
//! Anthropic Messages JSON shape, plus the streaming accumulator that turns
//! Anthropic SSE events into `StreamEvent`s. Shared by the direct Anthropic
//! adapter (`providers::anthropic`) and the Bedrock adapter
//! (`providers::bedrock`), which speaks the same body shape via
//! `InvokeModel`.
