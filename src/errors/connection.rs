//! Maps why a connection pool is broken, i.e. why the last connection to the node failed.

use pyo3::prelude::*;
use scylla::errors::{ConnectionError, ConnectionSetupRequestErrorKind, CqlRequestKind, DbError};

use crate::errors::{
    AddressTranslationFailed, ConnectTimeout, ConnectionAuthenticationFailed, ConnectionPoolBroken,
    ConnectionSetupFailed,
};

/// Maps `last_connection_error` of a broken pool.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn pool_broken_to_pyerr(
    py: Python<'_>,
    err: &ConnectionError,
    message: String,
) -> PyErr {
    match err {
        ConnectionError::ConnectTimeout => py_err!(ConnectTimeout, message),
        ConnectionError::TranslationError(_) => py_err!(AddressTranslationFailed, message),
        ConnectionError::ConnectionSetupRequestError(e) => {
            setup_request_error_to_pyerr(py, e.request_kind, &e.error, message)
        }
        ConnectionError::BrokenConnection(_)
        | ConnectionError::IoError(_)
        | ConnectionError::NoSourcePortForShard(_)
        | ConnectionError::UseKeyspaceError(_) => py_err!(ConnectionPoolBroken, message),
        _ => unreachable!("clippy testifies that the match is exhaustive"),
    }
}

/// A request the driver sends while opening a connection (STARTUP, AUTH_RESPONSE, ...) failed.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn setup_request_error_to_pyerr(
    py: Python<'_>,
    request_kind: CqlRequestKind,
    err: &ConnectionSetupRequestErrorKind,
    message: String,
) -> PyErr {
    match err {
        ConnectionSetupRequestErrorKind::DbError(DbError::AuthenticationError, _)
        | ConnectionSetupRequestErrorKind::MissingAuthentication
        | ConnectionSetupRequestErrorKind::StartAuthSessionError(_)
        | ConnectionSetupRequestErrorKind::AuthChallengeEvaluationError(_)
        | ConnectionSetupRequestErrorKind::AuthFinishError(_) => {
            py_err!(py, ConnectionAuthenticationFailed, message; request_kind)
        }
        ConnectionSetupRequestErrorKind::BrokenConnection(_) => {
            py_err!(ConnectionPoolBroken, message)
        }
        ConnectionSetupRequestErrorKind::DbError(_, _)
        | ConnectionSetupRequestErrorKind::CqlRequestSerialization(_)
        | ConnectionSetupRequestErrorKind::BodyExtensionsParseError(_)
        | ConnectionSetupRequestErrorKind::UnableToAllocStreamId
        | ConnectionSetupRequestErrorKind::UnexpectedResponse(_)
        | ConnectionSetupRequestErrorKind::CqlSupportedParseError(_)
        | ConnectionSetupRequestErrorKind::CqlAuthenticateParseError(_)
        | ConnectionSetupRequestErrorKind::CqlAuthSuccessParseError(_)
        | ConnectionSetupRequestErrorKind::CqlAuthChallengeParseError(_)
        | ConnectionSetupRequestErrorKind::CqlErrorParseError(_) => {
            py_err!(py, ConnectionSetupFailed, message; request_kind)
        }
        _ => unreachable!("clippy testifies that the match is exhaustive"),
    }
}
