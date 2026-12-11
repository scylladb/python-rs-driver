//! Maps why the driver has no connection to a node: it could not open one, or an open one died.

use pyo3::exceptions::PyOSError;
use pyo3::prelude::*;
use scylla::errors::{
    ConnectionError, ConnectionSetupRequestErrorKind, CqlRequestKind, DbError, TranslationError,
};

use crate::errors::{
    AddressTranslationFailed, BrokenConnection, ConnectFailed, ConnectTimeout,
    ConnectionAuthenticationFailed, ConnectionPoolBroken, ConnectionSetupFailed, with_cause,
};

/// Maps a broken pool; the error of its last connection is an attribute.
pub(crate) fn pool_broken_to_pyerr(
    py: Python<'_>,
    err: &ConnectionError,
    message: String,
) -> PyErr {
    let last_connection_error = connection_error_to_pyerr(py, err, err.to_string());
    py_err!(py, ConnectionPoolBroken, message; last_connection_error)
}

/// Maps the error of one connection: `ConnectFailed` if it did not open, `BrokenConnection` if it died later.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn connection_error_to_pyerr(
    py: Python<'_>,
    err: &ConnectionError,
    message: String,
) -> PyErr {
    match err {
        ConnectionError::ConnectTimeout => py_err!(ConnectTimeout, message),
        ConnectionError::TranslationError(e) => translation_error_to_pyerr(py, e, message),
        ConnectionError::ConnectionSetupRequestError(e) => {
            setup_request_error_to_pyerr(py, e.request_kind, &e.error, message)
        }
        ConnectionError::BrokenConnection(_) => py_err!(BrokenConnection, message),
        ConnectionError::IoError(e) => {
            with_cause(py_err!(ConnectFailed, message), io_error_to_pyerr(e))
        }
        ConnectionError::NoSourcePortForShard(_) | ConnectionError::UseKeyspaceError(_) => {
            py_err!(ConnectFailed, message)
        }
        _ => unreachable!("clippy testifies that the match is exhaustive"),
    }
}

/// The `OSError` subclass for the error, e.g. `ConnectionRefusedError`, with `errno` when the OS gave one.
fn io_error_to_pyerr(err: &std::io::Error) -> PyErr {
    match err.raw_os_error() {
        // OSError(errno, strerror) picks the subclass from errno.
        Some(errno) => PyOSError::new_err((errno, err.to_string())),
        None => PyErr::from(std::io::Error::new(err.kind(), err.to_string())),
    }
}

/// Keeps the exception raised by a Python `AddressTranslator`, or the I/O error, as the cause.
fn translation_error_to_pyerr(py: Python<'_>, err: &TranslationError, message: String) -> PyErr {
    let exc = py_err!(AddressTranslationFailed, message);
    let cause = match err {
        TranslationError::Custom(custom) => custom
            .downcast_ref::<PyErr>()
            .map(|cause| cause.clone_ref(py)),
        TranslationError::IoError(e) => Some(io_error_to_pyerr(e)),
        _ => None,
    };

    match cause {
        Some(cause) => with_cause(exc, cause),
        None => exc,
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
        ConnectionSetupRequestErrorKind::BrokenConnection(_)
        | ConnectionSetupRequestErrorKind::DbError(_, _)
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
