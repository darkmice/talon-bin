//! Public model contracts and native-provider adapter; no HTTP/model engine implementation.
pub mod config;
pub mod provider;
pub mod stream {
    mod event;
    pub use event::*;
}
pub use provider::r#trait::*;
pub use stream::StreamEvent;

#[derive(Debug, thiserror::Error)]
pub enum LlmError {
    #[error("Provider error: {0}")]
    ProviderError(String),
    #[error("Model not found: {0}")]
    ModelNotFound(String),
    #[error("API error: HTTP {status}: {message}")]
    ApiError { status: u16, message: String },
    #[error("Stream error: {0}")]
    StreamError(String),
    #[error("Rate limited, retry after {retry_after_ms}ms")]
    RateLimited { retry_after_ms: u64 },
    #[error("All retries exhausted after {attempts} attempts")]
    RetriesExhausted { attempts: u32 },
    #[error("Model does not support {capability}: {detail}")]
    UnsupportedCapability { capability: String, detail: String },
    #[error("Request cancelled")]
    Cancelled,
}
impl From<talon_runtime_transport::Error> for LlmError {
    fn from(error: talon_runtime_transport::Error) -> Self {
        Self::ProviderError(error.to_string())
    }
}

/// 脱敏 URL 用于日志/Debug 输出：剥离 userinfo、query string 与 fragment。
pub(crate) fn redact_url_for_log(raw: &str) -> String {
    let Some(scheme_end) = raw.find("://") else {
        return "<redacted-invalid-url>".to_string();
    };
    let scheme = &raw[..scheme_end];
    if scheme.is_empty()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return "<redacted-invalid-url>".to_string();
    }
    let after_scheme = &raw[scheme_end + 3..];
    let no_frag = after_scheme.split('#').next().unwrap_or("");
    let no_query = no_frag.split('?').next().unwrap_or("");
    let (authority, path) = match no_query.find('/') {
        Some(idx) => (&no_query[..idx], &no_query[idx..]),
        None => (no_query, ""),
    };
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    if host_port.is_empty() {
        return "<redacted-invalid-url>".to_string();
    }
    format!("{scheme}://{host_port}{path}")
}
