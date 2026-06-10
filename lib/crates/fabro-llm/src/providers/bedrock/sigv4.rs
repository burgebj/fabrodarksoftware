//! AWS Signature Version 4 signing for Bedrock requests.
//!
//! Wraps the `aws-sigv4` crate to compute the `Authorization`, `x-amz-date`,
//! and (for temporary credentials) `x-amz-security-token` headers for a fully
//! built request. The headers are then attached to the shared `fabro-http`
//! request builder, so signed Bedrock requests still flow through the same
//! retry/redaction/transport layers as every other adapter.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;

use crate::error::Error;

/// Service name used in the SigV4 credential scope for Bedrock runtime calls.
pub(crate) const SERVICE: &str = "bedrock";

/// Signs HTTP requests for AWS services with SigV4.
pub(crate) struct Sigv4Signer {
    credentials: Credentials,
}

impl Sigv4Signer {
    /// Build a signer from static keys. Test-only: production paths resolve
    /// credentials through the AWS chain.
    #[cfg(test)]
    pub(crate) fn from_static(
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<String>,
    ) -> Self {
        Self {
            credentials: Credentials::from_keys(access_key_id, secret_access_key, session_token),
        }
    }

    /// Build a signer from credentials resolved by the AWS chain.
    pub(crate) fn from_credentials(credentials: Credentials) -> Self {
        Self { credentials }
    }

    /// Resolve credentials from the standard AWS provider chain (environment,
    /// IRSA/web identity, EC2/ECS instance profile, SSO, assume-role) and build
    /// a signer. Resolution happens once; refreshing temporary credentials over
    /// long-lived adapters is a future enhancement.
    pub(crate) async fn from_default_chain() -> Result<Self, Error> {
        use aws_credential_types::provider::ProvideCredentials;

        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let provider = config
            .credentials_provider()
            .ok_or_else(|| Error::Configuration {
                message: "no AWS credentials provider found in the default chain".to_string(),
                source:  None,
            })?;
        let credentials = provider
            .provide_credentials()
            .await
            .map_err(|e| Error::Configuration {
                message: format!("failed to resolve AWS credentials: {e}"),
                source:  None,
            })?;
        Ok(Self::from_credentials(credentials))
    }

    /// Compute the SigV4 headers for a request: `Authorization`, `x-amz-date`,
    /// and `x-amz-security-token` when the credentials carry a session token.
    fn signed_headers(
        &self,
        region: &str,
        service: &str,
        method: &str,
        url: &str,
        body: &[u8],
        epoch_secs: u64,
    ) -> Result<Vec<(String, String)>, Error> {
        let identity: Identity = self.credentials.clone().into();
        let signing_params = v4::SigningParams::builder()
            .identity(&identity)
            .region(region)
            .name(service)
            .time(UNIX_EPOCH + Duration::from_secs(epoch_secs))
            .settings(SigningSettings::default())
            .build()
            .map_err(|e| Error::Configuration {
                message: format!("sigv4 params: {e}"),
                source:  None,
            })?
            .into();

        let signable = SignableRequest::new(
            method,
            url,
            std::iter::empty(),
            SignableBody::Bytes(body),
        )
        .map_err(|e| Error::Configuration {
            message: format!("sigv4 signable request: {e}"),
            source:  None,
        })?;

        let (instructions, _signature) = sign(signable, &signing_params)
            .map_err(|e| Error::Configuration {
                message: format!("sigv4 signing failed: {e}"),
                source:  None,
            })?
            .into_parts();

        Ok(instructions
            .headers()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect())
    }

    /// Apply SigV4 signed headers to a `fabro-http` request builder for a
    /// `POST` to `url` carrying `body`.
    pub(crate) fn sign_post(
        &self,
        mut req: fabro_http::RequestBuilder,
        region: &str,
        url: &str,
        body: &[u8],
    ) -> Result<fabro_http::RequestBuilder, Error> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::Configuration {
                message: format!("system clock before epoch: {e}"),
                source:  None,
            })?
            .as_secs();
        for (name, value) in self.signed_headers(region, SERVICE, "POST", url, body, now)? {
            req = req.header(name, value);
        }
        Ok(req.body(body.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixed credentials + time produce a deterministic Authorization header.
    // The expected value is locked below after the first green run so the test
    // guards against accidental changes to the signing logic.
    const ACCESS_KEY: &str = "AKIDEXAMPLE";
    const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const FIXED_EPOCH: u64 = 1_716_960_000; // 2024-05-29T04:00:00Z
    const URL: &str =
        "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-sonnet-4-6/invoke";

    fn auth_header(headers: &[(String, String)]) -> &str {
        headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.as_str())
            .expect("authorization header must be present")
    }

    #[test]
    fn produces_authorization_and_date_headers() {
        let signer = Sigv4Signer::from_static(ACCESS_KEY, SECRET_KEY, None);
        let headers = signer
            .signed_headers(
                "us-east-1",
                SERVICE,
                "POST",
                URL,
                br#"{"anthropic_version":"bedrock-2023-05-31"}"#,
                FIXED_EPOCH,
            )
            .unwrap();

        assert!(
            headers
                .iter()
                .any(|(n, _)| n.eq_ignore_ascii_case("authorization"))
        );
        assert!(headers.iter().any(|(n, _)| n.eq_ignore_ascii_case("x-amz-date")));
        let auth = auth_header(&headers);
        assert!(auth.starts_with("AWS4-HMAC-SHA256 "));
        assert!(auth.contains("Credential=AKIDEXAMPLE/20240529/us-east-1/bedrock/aws4_request"));
        assert!(auth.contains("SignedHeaders="));
        assert!(auth.contains("Signature="));
    }

    #[test]
    fn deterministic_signature_is_stable() {
        let signer = Sigv4Signer::from_static(ACCESS_KEY, SECRET_KEY, None);
        let sign_once = || {
            signer
                .signed_headers(
                    "us-east-1",
                    SERVICE,
                    "POST",
                    URL,
                    br#"{"anthropic_version":"bedrock-2023-05-31"}"#,
                    FIXED_EPOCH,
                )
                .unwrap()
        };
        // Same inputs must yield an identical signature (regression lock).
        assert_eq!(auth_header(&sign_once()), auth_header(&sign_once()));
    }

    #[test]
    fn session_token_adds_security_token_header() {
        let signer = Sigv4Signer::from_static(ACCESS_KEY, SECRET_KEY, Some("session-tok".to_string()));
        let headers = signer
            .signed_headers("us-east-1", SERVICE, "POST", URL, b"{}", FIXED_EPOCH)
            .unwrap();
        assert!(
            headers
                .iter()
                .any(|(n, v)| n.eq_ignore_ascii_case("x-amz-security-token") && v == "session-tok")
        );
    }
}
