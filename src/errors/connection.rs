//! Maps why the driver has no connection to a node: it could not open one, or an open one died.

use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyOSError;
use pyo3::prelude::*;
use scylla::errors::{
    BrokenConnectionError, BrokenConnectionErrorKind, ConnectionError,
    ConnectionSetupRequestErrorKind, CqlRequestKind, DbError, TranslationError,
};

use crate::errors::request::{db_error_to_pyerr, use_keyspace_error_to_pyerr};
use crate::errors::{
    AddressTranslationFailed, BrokenConnection, ConnectFailed, ConnectTimeout,
    ConnectionAuthenticationFailed, ConnectionPoolBroken, ConnectionSetupFailed, ToPyAttr,
    with_cause,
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
        ConnectionError::BrokenConnection(e) => broken_connection_to_pyerr(py, e, message),
        ConnectionError::ConnectionSetupRequestError(e) => {
            setup_request_error_to_pyerr(py, e.request_kind, &e.error, message)
        }
        ConnectionError::IoError(e) => {
            with_cause(py_err!(ConnectFailed, message), io_error_to_pyerr(e))
        }
        ConnectionError::UseKeyspaceError(e) => {
            let cause = use_keyspace_error_to_pyerr(py, e, e.to_string());
            with_cause(py_err!(ConnectFailed, message), cause)
        }
        ConnectionError::NoSourcePortForShard(_) => py_err!(ConnectFailed, message),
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

/// Why an established connection died.
#[pyclass(
    module = "scylla.errors",
    name = "BrokenConnectionKind",
    frozen,
    from_py_object,
    eq,
    eq_int
)]
#[derive(Debug, Copy, Clone, PartialEq)]
#[non_exhaustive]
pub enum PyBrokenConnectionKind {
    KeepaliveTimeout,
    KeepaliveFailed,
    WriteFailed,
    FrameParseFailed,
    UnexpectedStreamId,
    EventHandlingFailed,
    TooManyOrphanedStreams,
    ChannelClosed,
}

impl From<&BrokenConnectionErrorKind> for PyBrokenConnectionKind {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn from(kind: &BrokenConnectionErrorKind) -> Self {
        match kind {
            BrokenConnectionErrorKind::KeepaliveTimeout(_) => Self::KeepaliveTimeout,
            BrokenConnectionErrorKind::KeepaliveRequestError(_) => Self::KeepaliveFailed,
            BrokenConnectionErrorKind::WriteError(_) => Self::WriteFailed,
            BrokenConnectionErrorKind::FrameHeaderParseError(_) => Self::FrameParseFailed,
            BrokenConnectionErrorKind::UnexpectedStreamId(_) => Self::UnexpectedStreamId,
            BrokenConnectionErrorKind::CqlEventHandlingError(_) => Self::EventHandlingFailed,
            BrokenConnectionErrorKind::TooManyOrphanedStreamIds(_) => Self::TooManyOrphanedStreams,
            BrokenConnectionErrorKind::ChannelError => Self::ChannelClosed,
            _ => unreachable!("clippy testifies that the match is exhaustive"),
        }
    }
}

impl ToPyAttr for PyBrokenConnectionKind {
    fn to_py_attr<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        (*self).into_bound_py_any(py)
    }
}

/// Maps the death of an established connection; the reason is reachable only by downcasting.
pub(crate) fn broken_connection_to_pyerr(
    py: Python<'_>,
    err: &BrokenConnectionError,
    message: String,
) -> PyErr {
    let kind = err
        .downcast_ref::<BrokenConnectionErrorKind>()
        .map(PyBrokenConnectionKind::from);
    py_err!(py, BrokenConnection, message; kind)
}

/// Why a connection setup request failed; auth failures have their own class.
#[pyclass(
    module = "scylla.errors",
    name = "ConnectionSetupErrorKind",
    frozen,
    from_py_object,
    eq,
    eq_int
)]
#[derive(Debug, Copy, Clone, PartialEq)]
#[non_exhaustive]
pub enum PyConnectionSetupErrorKind {
    RequestEncodingFailed,
    BodyExtensionsParseFailed,
    ConnectionBusy,
    BrokenConnection,
    DatabaseError,
    UnexpectedResponse,
    SupportedResponseParseFailed,
    AuthenticateResponseParseFailed,
    AuthSuccessResponseParseFailed,
    AuthChallengeResponseParseFailed,
    ErrorResponseParseFailed,
}

impl ToPyAttr for PyConnectionSetupErrorKind {
    fn to_py_attr<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        (*self).into_bound_py_any(py)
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
    let kind = match err {
        ConnectionSetupRequestErrorKind::MissingAuthentication
        | ConnectionSetupRequestErrorKind::StartAuthSessionError(_)
        | ConnectionSetupRequestErrorKind::AuthChallengeEvaluationError(_)
        | ConnectionSetupRequestErrorKind::AuthFinishError(_) => {
            return py_err!(py, ConnectionAuthenticationFailed, message; request_kind);
        }
        ConnectionSetupRequestErrorKind::BrokenConnection(e) => {
            let kind = PyConnectionSetupErrorKind::BrokenConnection;
            let exc = py_err!(py, ConnectionSetupFailed, message; request_kind, kind);
            return with_cause(exc, broken_connection_to_pyerr(py, e, e.to_string()));
        }
        ConnectionSetupRequestErrorKind::DbError(DbError::AuthenticationError, _) => {
            return py_err!(py, ConnectionAuthenticationFailed, message; request_kind);
        }
        ConnectionSetupRequestErrorKind::DbError(error, reason) => {
            let kind = PyConnectionSetupErrorKind::DatabaseError;
            let exc = py_err!(py, ConnectionSetupFailed, message; request_kind, kind);
            let cause_message = format!("{error}, Error message: {reason}");
            return with_cause(exc, db_error_to_pyerr(py, error, reason, cause_message));
        }
        ConnectionSetupRequestErrorKind::CqlRequestSerialization(_) => {
            PyConnectionSetupErrorKind::RequestEncodingFailed
        }
        ConnectionSetupRequestErrorKind::BodyExtensionsParseError(_) => {
            PyConnectionSetupErrorKind::BodyExtensionsParseFailed
        }
        ConnectionSetupRequestErrorKind::UnableToAllocStreamId => {
            PyConnectionSetupErrorKind::ConnectionBusy
        }
        ConnectionSetupRequestErrorKind::UnexpectedResponse(_) => {
            PyConnectionSetupErrorKind::UnexpectedResponse
        }
        ConnectionSetupRequestErrorKind::CqlSupportedParseError(_) => {
            PyConnectionSetupErrorKind::SupportedResponseParseFailed
        }
        ConnectionSetupRequestErrorKind::CqlAuthenticateParseError(_) => {
            PyConnectionSetupErrorKind::AuthenticateResponseParseFailed
        }
        ConnectionSetupRequestErrorKind::CqlAuthSuccessParseError(_) => {
            PyConnectionSetupErrorKind::AuthSuccessResponseParseFailed
        }
        ConnectionSetupRequestErrorKind::CqlAuthChallengeParseError(_) => {
            PyConnectionSetupErrorKind::AuthChallengeResponseParseFailed
        }
        ConnectionSetupRequestErrorKind::CqlErrorParseError(_) => {
            PyConnectionSetupErrorKind::ErrorResponseParseFailed
        }
        _ => unreachable!("clippy testifies that the match is exhaustive"),
    };
    py_err!(py, ConnectionSetupFailed, message; request_kind, kind)
}
