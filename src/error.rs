use std::any::Any;
use std::fmt;

use crate::SessionConflict;

/// Structured error type returned by `saysion` operations and built-in stores.
///
/// Callers can match directly on variants (such as [`SessionError::Conflict`],
/// [`SessionError::InvalidToken`], or [`SessionError::PayloadTooLarge`]), use
/// convenience predicates ([`Self::is_conflict`], [`Self::is_invalid_token`],
/// [`Self::is_payload_too_large`]), or downcast underlying errors via
/// [`Self::downcast_ref`].
#[derive(Debug)]
#[non_exhaustive]
pub enum SessionError {
    /// A persisted session was removed, replaced, or concurrently rotated.
    Conflict(SessionConflict),
    /// A cookie token or stored session identifier was malformed or mismatched.
    InvalidToken(String),
    /// A session payload exceeded a store or transport byte limit.
    PayloadTooLarge {
        /// Maximum permitted byte length.
        max_bytes: usize,
        /// Human-readable description of the exceeded limit.
        message: String,
    },
    /// The selected store cannot perform the requested operation.
    UnsupportedOperation(&'static str),
    /// Invalid configuration or argument supplied to a session or store API.
    InvalidInput(String),
    /// JSON serialization or deserialization failed.
    Json(serde_json::Error),
    /// Binary `postcard` serialization or deserialization failed.
    Postcard(postcard::Error),
    /// Base64 decoding of a session cookie or token failed.
    Base64(base64::DecodeError),
    /// Cryptographic codec operation (HMAC/AEAD) or wire layout check failed.
    Codec(String),
    /// Redis backend error.
    #[cfg(feature = "redis")]
    Redis(redis::RedisError),
    /// MongoDB backend error.
    #[cfg(feature = "mongodb")]
    MongoDb(mongodb::error::Error),
    /// BSON serialization error.
    #[cfg(feature = "mongodb")]
    Bson(mongodb::bson::ser::Error),
    /// SQLx database backend error.
    #[cfg(any(
        feature = "sqlx-postgres",
        feature = "sqlx-sqlite",
        feature = "sqlx-mysql"
    ))]
    Sqlx(sqlx::Error),
    /// Custom or boxed backend error from external [`crate::SessionStore`]
    /// implementations.
    Backend(Box<dyn std::error::Error + Send + Sync + 'static>),
}

impl SessionError {
    /// Wrap an arbitrary backend error from a custom [`crate::SessionStore`].
    pub fn backend(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(error))
    }

    /// Construct a [`SessionError::PayloadTooLarge`] error.
    pub fn payload_too_large(max_bytes: usize, message: impl Into<String>) -> Self {
        Self::PayloadTooLarge {
            max_bytes,
            message: message.into(),
        }
    }

    /// Construct a [`SessionError::InvalidToken`] error.
    pub fn invalid_token(message: impl Into<String>) -> Self {
        Self::InvalidToken(message.into())
    }

    /// Construct a [`SessionError::InvalidInput`] error.
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::InvalidInput(message.into())
    }

    /// Construct a [`SessionError::Codec`] error.
    pub fn codec(message: impl Into<String>) -> Self {
        Self::Codec(message.into())
    }

    /// Returns `true` when this error is a [`SessionConflict`].
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict(_))
    }

    /// Returns `true` when this error indicates a malformed or mismatched token.
    pub fn is_invalid_token(&self) -> bool {
        matches!(self, Self::InvalidToken(_) | Self::Base64(_))
    }

    /// Returns `true` when this error indicates an oversized session payload.
    pub fn is_payload_too_large(&self) -> bool {
        matches!(self, Self::PayloadTooLarge { .. })
    }

    /// Downcast the underlying concrete error type, if it matches `E`.
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E> {
        if let Some(err) = (self as &dyn Any).downcast_ref::<E>() {
            return Some(err);
        }
        match self {
            Self::Conflict(err) => (err as &dyn Any).downcast_ref::<E>(),
            Self::Json(err) => (err as &dyn Any).downcast_ref::<E>(),
            Self::Postcard(err) => (err as &dyn Any).downcast_ref::<E>(),
            Self::Base64(err) => (err as &dyn Any).downcast_ref::<E>(),
            #[cfg(feature = "redis")]
            Self::Redis(err) => (err as &dyn Any).downcast_ref::<E>(),
            #[cfg(feature = "mongodb")]
            Self::MongoDb(err) => (err as &dyn Any).downcast_ref::<E>(),
            #[cfg(feature = "mongodb")]
            Self::Bson(err) => (err as &dyn Any).downcast_ref::<E>(),
            #[cfg(any(
                feature = "sqlx-postgres",
                feature = "sqlx-sqlite",
                feature = "sqlx-mysql"
            ))]
            Self::Sqlx(err) => (err as &dyn Any).downcast_ref::<E>(),
            Self::Backend(err) => err.downcast_ref::<E>(),
            Self::UnsupportedOperation(_)
            | Self::InvalidToken(_)
            | Self::PayloadTooLarge { .. }
            | Self::InvalidInput(_)
            | Self::Codec(_) => None,
        }
    }

    /// Returns `true` if the underlying error has concrete type `E`.
    pub fn is<E: std::error::Error + 'static>(&self) -> bool {
        self.downcast_ref::<E>().is_some()
    }
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict(err) => err.fmt(f),
            Self::UnsupportedOperation(operation) => {
                write!(f, "session store does not support {operation}")
            }
            Self::InvalidToken(msg) | Self::InvalidInput(msg) | Self::Codec(msg) => {
                f.write_str(msg)
            }
            Self::PayloadTooLarge { message, .. } => f.write_str(message),
            Self::Json(err) => err.fmt(f),
            Self::Postcard(err) => err.fmt(f),
            Self::Base64(err) => err.fmt(f),
            #[cfg(feature = "redis")]
            Self::Redis(err) => err.fmt(f),
            #[cfg(feature = "mongodb")]
            Self::MongoDb(err) => err.fmt(f),
            #[cfg(feature = "mongodb")]
            Self::Bson(err) => err.fmt(f),
            #[cfg(any(
                feature = "sqlx-postgres",
                feature = "sqlx-sqlite",
                feature = "sqlx-mysql"
            ))]
            Self::Sqlx(err) => err.fmt(f),
            Self::Backend(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for SessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Conflict(err) => Some(err),
            Self::Json(err) => Some(err),
            Self::Postcard(err) => Some(err),
            Self::Base64(err) => Some(err),
            #[cfg(feature = "redis")]
            Self::Redis(err) => Some(err),
            #[cfg(feature = "mongodb")]
            Self::MongoDb(err) => Some(err),
            #[cfg(feature = "mongodb")]
            Self::Bson(err) => Some(err),
            #[cfg(any(
                feature = "sqlx-postgres",
                feature = "sqlx-sqlite",
                feature = "sqlx-mysql"
            ))]
            Self::Sqlx(err) => Some(err),
            Self::Backend(err) => Some(err.as_ref()),
            Self::UnsupportedOperation(_)
            | Self::InvalidToken(_)
            | Self::PayloadTooLarge { .. }
            | Self::InvalidInput(_)
            | Self::Codec(_) => None,
        }
    }
}

impl From<SessionConflict> for SessionError {
    fn from(err: SessionConflict) -> Self {
        Self::Conflict(err)
    }
}

impl From<serde_json::Error> for SessionError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

impl From<postcard::Error> for SessionError {
    fn from(err: postcard::Error) -> Self {
        Self::Postcard(err)
    }
}

impl From<base64::DecodeError> for SessionError {
    fn from(err: base64::DecodeError) -> Self {
        Self::Base64(err)
    }
}

impl From<time::error::ConversionRange> for SessionError {
    fn from(err: time::error::ConversionRange) -> Self {
        Self::InvalidInput(err.to_string())
    }
}

impl From<std::num::TryFromIntError> for SessionError {
    fn from(err: std::num::TryFromIntError) -> Self {
        Self::InvalidInput(err.to_string())
    }
}

impl From<std::io::Error> for SessionError {
    fn from(err: std::io::Error) -> Self {
        Self::Backend(Box::new(err))
    }
}

#[cfg(feature = "signed-cookie")]
impl From<hmac::digest::InvalidLength> for SessionError {
    fn from(err: hmac::digest::InvalidLength) -> Self {
        Self::Codec(err.to_string())
    }
}

#[cfg(feature = "redis")]
impl From<redis::RedisError> for SessionError {
    fn from(err: redis::RedisError) -> Self {
        Self::Redis(err)
    }
}

#[cfg(feature = "mongodb")]
impl From<mongodb::error::Error> for SessionError {
    fn from(err: mongodb::error::Error) -> Self {
        Self::MongoDb(err)
    }
}

#[cfg(feature = "mongodb")]
impl From<mongodb::bson::ser::Error> for SessionError {
    fn from(err: mongodb::bson::ser::Error) -> Self {
        Self::Bson(err)
    }
}

#[cfg(any(
    feature = "sqlx-postgres",
    feature = "sqlx-sqlite",
    feature = "sqlx-mysql"
))]
impl From<sqlx::Error> for SessionError {
    fn from(err: sqlx::Error) -> Self {
        Self::Sqlx(err)
    }
}
