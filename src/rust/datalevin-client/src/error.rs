//! Client errors, mirroring the JVM wire `:error` keys.

use datalevin_codec::value::{Keyword, Value};
use std::fmt;

/// Error kind, mirroring the `:error` keyword in server `ex-data`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// `:protocol/message-too-large`
    MessageTooLarge { size: usize, max: usize },
    /// `:socket/timeout`
    Timeout { phase: &'static str },
    /// `:client/closed`
    Closed,
    /// `:server/busy` (retryable backpressure)
    ServerBusy,
    /// `:prepared/missing`, `:prepared/invalid-handle`
    PreparedMissing,
    /// `:prepared/unsupported`
    PreparedUnsupported,
    /// `:prepared/invalid-handle` family
    InvalidHandle,
    /// `:ha/write-indeterminate`
    WriteIndeterminate,
    /// Server refused a feature this client requires negotiation for.
    UnsupportedFeature { feature: String },
    /// Any other `:error` keyword, preserved verbatim.
    Server(Keyword),
    /// Transport-level failure (connect/read/write), message preserved.
    Transport(String),
    /// A response/value this client cannot represent (plan section 6).
    UnsupportedValue { class: String },
    /// Malformed wire data from the peer.
    Protocol(String),
}

impl ErrorKind {
    /// The `:error` keyword name, when the kind has one.
    pub fn keyword(&self) -> Option<Keyword> {
        Some(match self {
            ErrorKind::MessageTooLarge { .. } => Keyword::from("protocol/message-too-large"),
            ErrorKind::Timeout { .. } => Keyword::from("socket/timeout"),
            ErrorKind::Closed => Keyword::from("client/closed"),
            ErrorKind::ServerBusy => Keyword::from("server/busy"),
            ErrorKind::PreparedMissing => Keyword::from("prepared/missing"),
            ErrorKind::PreparedUnsupported => Keyword::from("prepared/unsupported"),
            ErrorKind::InvalidHandle => Keyword::from("prepared/invalid-handle"),
            ErrorKind::WriteIndeterminate => Keyword::from("ha/write-indeterminate"),
            ErrorKind::Server(keyword) => keyword.clone(),
            _ => return None,
        })
    }

    /// Map a server `:error` keyword to a kind.
    pub fn from_keyword(keyword: Keyword) -> Self {
        match keyword.as_ref() {
            "protocol/message-too-large" => ErrorKind::Server(keyword),
            "server/busy" => ErrorKind::ServerBusy,
            "prepared/missing" => ErrorKind::PreparedMissing,
            "prepared/unsupported" => ErrorKind::PreparedUnsupported,
            "prepared/invalid-handle" => ErrorKind::InvalidHandle,
            "ha/write-indeterminate" => ErrorKind::WriteIndeterminate,
            "client/closed" => ErrorKind::Closed,
            "socket/timeout" => ErrorKind::Timeout { phase: "request" },
            _ => ErrorKind::Server(keyword),
        }
    }
}

/// A client error: kind, JVM message text, and remaining `ex-data`.
#[derive(Clone, Debug, PartialEq)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
    pub data: Vec<(Keyword, Value)>,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            data: Vec::new(),
        }
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Transport(message.into()), "transport error")
    }

    pub fn unsupported_feature(feature: impl Into<String>) -> Self {
        let feature = feature.into();
        Self::new(
            ErrorKind::UnsupportedFeature {
                feature: feature.clone(),
            },
            format!("unsupported feature: {feature}"),
        )
    }

    /// Error from a server `:error-response` message map.
    pub fn from_response(message: &str, data: &[(Keyword, Value)]) -> Self {
        let keyword = data
            .iter()
            .find(|(k, _)| k.as_ref() == "error")
            .and_then(|(_, v)| match v {
                Value::Keyword(k) => Some(k.clone()),
                _ => None,
            });
        let mut kind = keyword
            .map(ErrorKind::from_keyword)
            .unwrap_or(ErrorKind::Server(Keyword::from("unknown")));
        if let ErrorKind::Server(k) = &kind {
            if k.as_ref() == "protocol/message-too-large" {
                let size = data
                    .iter()
                    .find(|(k, _)| k.as_ref() == "size")
                    .and_then(|(_, v)| match v {
                        Value::Long(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap_or(0);
                let max = data
                    .iter()
                    .find(|(k, _)| k.as_ref() == "max-message-size")
                    .and_then(|(_, v)| match v {
                        Value::Long(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap_or(0);
                kind = ErrorKind::MessageTooLarge {
                    size: size as usize,
                    max: max as usize,
                };
            }
        }
        Self {
            kind,
            message: message.to_string(),
            data: data.to_vec(),
        }
    }

    /// Whether this error came back as an indeterminate write outcome.
    pub fn is_indeterminate(&self) -> bool {
        matches!(self.kind, ErrorKind::WriteIndeterminate)
    }

    /// The original client-operation id preserved in an indeterminate
    /// error's data, for a safe retry with the same operation (the
    /// server returns its recorded outcome instead of reapplying).
    pub fn client_op_id(&self) -> Option<[u8; 16]> {
        self.data.iter().find_map(|(k, v)| {
            if k.as_ref() == "client-op-id" {
                match v {
                    Value::Uuid(bytes) => Some(*bytes),
                    _ => None,
                }
            } else {
                None
            }
        })
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

impl From<datalevin_codec::value::ValueError> for Error {
    fn from(error: datalevin_codec::value::ValueError) -> Self {
        match error {
            datalevin_codec::value::ValueError::Refused { class } => Error::new(
                ErrorKind::UnsupportedValue {
                    class: class.clone(),
                },
                format!("value outside the public data model: {class}"),
            ),
            other => Error::new(ErrorKind::Protocol(other.to_string()), other.to_string()),
        }
    }
}

impl From<datalevin_codec::value::ConvertError> for Error {
    fn from(error: datalevin_codec::value::ConvertError) -> Self {
        Error::new(ErrorKind::Protocol(error.to_string()), error.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Error::new(ErrorKind::Transport(error.to_string()), error.to_string())
    }
}
