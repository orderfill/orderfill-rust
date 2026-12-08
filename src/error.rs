//! One error type, carrying the server's own code and hint.
//!
//! The hint is there because a caller reading an error should be able to fix itself
//! without going and reading the docs. When the API says a symbol is not available,
//! it also says which call lists the ones that are.

use std::fmt;

use serde_json::Value;

/// The API's error codes (spec §7), plus `Network` for a request that never arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorCode {
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    Conflict,
    PlanLimit,
    /// The broker refused the account's stored login. Never retried.
    LoginFailed,
    /// OrderFill has not reached the account's server before and is finding it. Retry in minutes.
    ServerUnknown,
    RateLimited,
    Internal,
    /// The account's platform cannot do this. `details["capability"]` names what is missing.
    NotSupported,
    UpstreamFailed,
    Network,
    /// A wait or a call ran out of time (connect waiting for the account, a socket call). Retryable.
    Timeout,
    /// The client was closed. Not retryable.
    Closed,
    /// A code this version of the crate does not know yet.
    Other(String),
}

impl ErrorCode {
    pub fn parse(code: &str) -> Self {
        match code {
            "bad_request" => Self::BadRequest,
            "unauthorized" => Self::Unauthorized,
            "forbidden" => Self::Forbidden,
            "not_found" => Self::NotFound,
            "conflict" => Self::Conflict,
            "plan_limit" => Self::PlanLimit,
            "login_failed" => Self::LoginFailed,
            "server_unknown" => Self::ServerUnknown,
            "rate_limited" => Self::RateLimited,
            "internal" => Self::Internal,
            "not_supported" => Self::NotSupported,
            "upstream_failed" => Self::UpstreamFailed,
            "network" => Self::Network,
            "timeout" => Self::Timeout,
            "closed" => Self::Closed,
            other => Self::Other(other.to_string()),
        }
    }

    /// The wire spelling, e.g. `"bad_request"`.
    pub fn as_str(&self) -> &str {
        match self {
            Self::BadRequest => "bad_request",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::PlanLimit => "plan_limit",
            Self::LoginFailed => "login_failed",
            Self::ServerUnknown => "server_unknown",
            Self::RateLimited => "rate_limited",
            Self::Internal => "internal",
            Self::NotSupported => "not_supported",
            Self::UpstreamFailed => "upstream_failed",
            Self::Network => "network",
            Self::Timeout => "timeout",
            Self::Closed => "closed",
            Self::Other(code) => code,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    /// HTTP status; 0 when the request never reached the API.
    pub status: u16,
    pub details: Option<Value>,
    pub request_id: Option<String>,
}

impl Error {
    pub(crate) fn network(message: impl Into<String>) -> Self {
        Self { code: ErrorCode::Network, message: message.into(), status: 0, details: None, request_id: None }
    }

    pub(crate) fn new(code: ErrorCode, message: impl Into<String>, status: u16) -> Self {
        Self { code, message: message.into(), status, details: None, request_id: None }
    }

    pub(crate) fn closed() -> Self {
        Self::new(ErrorCode::Closed, "The client was closed", 0)
    }

    /// What to do next, when the API said. Show it to the user as it is.
    pub fn hint(&self) -> Option<&str> {
        self.details.as_ref()?.get("hint")?.as_str()
    }

    /// Whether trying again could work (spec §7). By code, not status: a 501
    /// `not_supported` is a server status that no retry will change.
    pub fn retryable(&self) -> bool {
        matches!(
            self.code,
            ErrorCode::RateLimited | ErrorCode::Internal | ErrorCode::UpstreamFailed | ErrorCode::Network | ErrorCode::Timeout
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.message)?;
        if let Some(hint) = self.hint() {
            write!(f, " ({hint})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
