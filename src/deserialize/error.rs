use std::error::Error;
use std::fmt;

use pyo3::exceptions::PyTypeError;
use pyo3::intern;
use pyo3::prelude::*;

use crate::errors::execution::DriverExecuteError;
use crate::errors::{
    DeserializeFailedError, ReadAdapterError, RowFactoryError, UnsupportedTypeDeserializationError,
    get_type_name, with_cause,
};

/* Row factory errors */

/// A row factory that is not valid, or that failed to prepare for a page or to build a row.
#[derive(Debug, thiserror::Error)]
pub enum DriverRowFactoryError {
    #[error(
        "invalid row factory '{type_name}': expected a RowFactory instance or a callable taking \
         the row values"
    )]
    InvalidFactory { type_name: String },

    #[error(
        "invalid ClassRowFactory target '{type_name}': expected a callable accepting the column \
         names as keyword arguments"
    )]
    InvalidClass { type_name: String },

    #[error(
        "'prepare' returned an invalid row builder '{type_name}': expected a callable taking the \
         row values"
    )]
    UncallableBuilder { type_name: String },

    #[error("Failed to prepare the row factory for the result metadata")]
    PrepareFailed { source: PyErr },

    #[error("Failed to build a row with the row factory")]
    BuildFailed { source: PyErr },
}

impl DriverRowFactoryError {
    /* Constructors */

    pub(crate) fn invalid_factory(obj: Borrowed<PyAny>) -> Self {
        let type_name = get_type_name(obj);
        Self::InvalidFactory { type_name }
    }

    pub(crate) fn invalid_class(obj: Borrowed<PyAny>) -> Self {
        let type_name = get_type_name(obj);
        Self::InvalidClass { type_name }
    }

    pub(crate) fn uncallable_builder(obj: Borrowed<PyAny>) -> Self {
        let type_name = get_type_name(obj);
        Self::UncallableBuilder { type_name }
    }

    pub(crate) fn prepare_failed(source: PyErr) -> Self {
        Self::PrepareFailed { source }
    }

    pub(crate) fn build_failed(source: PyErr) -> Self {
        Self::BuildFailed { source }
    }
}

impl From<DriverRowFactoryError> for PyErr {
    fn from(e: DriverRowFactoryError) -> PyErr {
        let message = e.to_string();
        match e {
            DriverRowFactoryError::InvalidFactory { .. }
            | DriverRowFactoryError::InvalidClass { .. } => PyTypeError::new_err(message),
            DriverRowFactoryError::UncallableBuilder { .. } => RowFactoryError::new_err(message),
            DriverRowFactoryError::PrepareFailed { source }
            | DriverRowFactoryError::BuildFailed { source } => {
                with_cause(RowFactoryError::new_err(message), source)
            }
        }
    }
}

/* Row iteration errors */

#[derive(Debug, thiserror::Error)]
pub(crate) enum DriverRowIterationError {
    /// An error occurred during deserialization of a CQL value into a Python object.
    #[error(transparent)]
    Deserialization(#[from] DriverDeserializationError),
    /// The request for the next page failed; raised as on the first page.
    #[error(transparent)]
    FailedToFetchNextPage(DriverExecuteError),
    /// The row factory failed to prepare for the next page, or to build a row.
    #[error(transparent)]
    RowFactory(#[from] DriverRowFactoryError),
}

impl From<DriverRowIterationError> for PyErr {
    fn from(e: DriverRowIterationError) -> PyErr {
        match e {
            DriverRowIterationError::Deserialization(e) => e.into(),
            DriverRowIterationError::FailedToFetchNextPage(e) => e.into(),
            DriverRowIterationError::RowFactory(e) => e.into(),
        }
    }
}

/* Deserialization errors */

/// Errors that can occur during deserialization of CQL values into Python objects.
#[derive(Debug)]
#[must_use]
pub(crate) struct DriverDeserializationError {
    pub kind: DeserializationErrorKind,
    pub location: DeserializationErrorLocation,
}

/// Structured information about where in the data the deserialization error occurred,
/// to provide better context in error messages and for debugging.
#[derive(Debug, Clone, Default)]
pub(crate) struct DeserializationErrorLocation {
    pub column_name: Option<Box<str>>,
    pub column_index: Option<usize>,
    pub inner: Box<[InnerSegment]>,
}

/// Represents a segment in the path to the value that failed to deserialize, for nested structures.
#[derive(Debug, Clone, thiserror::Error)]
pub(crate) enum InnerSegment {
    /// An index into a sequence (list/set) where the error occurred.
    #[error("sequence[{0}]")]
    SequenceIndex(usize),
    /// An index into a map where the error occurred.
    #[error("map[{0}]")]
    MapIndex(usize),
    /// An index into a tuple where the error occurred.
    #[error("tuple[{0}]")]
    TupleIndex(usize),
    /// A field name in a UDT where the error occurred.
    #[error("udt.{0}")]
    UdtField(Box<str>),
    /// An index into a vector where the error occurred.
    #[error("vector[{0}]")]
    VectorIndex(usize),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum DeserializationErrorKind {
    /// The CQL type is not supported by the deserializer
    /// (e.g. an unknown custom type, or a new type added in Scylla that we haven't implemented yet).
    #[error("Unsupported CQL type: {cql}")]
    UnsupportedType { cql: Box<str> },
    /// An error occurred during deserialization in the Rust driver.
    #[error("{source}")]
    ScyllaDecodeFailed {
        source: scylla::deserialize::DeserializationError,
    },
    /// The driver could not make the Python object of a decoded value.
    #[error("Python conversion failed")]
    PythonConversionFailed { source: Box<pyo3::PyErr> },
    /// A registered UDT class raised.
    #[error("Read adapter failed")]
    ReadAdapterFailed { source: Box<pyo3::PyErr> },
}

impl DeserializationErrorLocation {
    fn is_empty(&self) -> bool {
        self.column_name.is_none() && self.column_index.is_none() && self.inner.is_empty()
    }
}

impl fmt::Display for DeserializationErrorLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts: Vec<String> = Vec::new();

        if let Some(col) = &self.column_name {
            parts.push(format!("column_name={col}"));
        }
        if let Some(index) = &self.column_index {
            parts.push(format!("column_index={index}"));
        }
        parts.extend(self.inner.iter().map(InnerSegment::to_string));

        write!(f, "{}", parts.join(" -> "))
    }
}

impl fmt::Display for DriverDeserializationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind)?;
        if !self.location.is_empty() {
            write!(f, " ({})", self.location)?;
        }
        Ok(())
    }
}

impl Error for DriverDeserializationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.kind.source()
    }
}

impl DriverDeserializationError {
    /* Constructors */

    pub(crate) fn unsupported_type(cql: impl Into<Box<str>>) -> Self {
        Self {
            kind: DeserializationErrorKind::UnsupportedType { cql: cql.into() },
            location: DeserializationErrorLocation::default(),
        }
    }

    pub(crate) fn scylla_decode_failed(source: scylla::deserialize::DeserializationError) -> Self {
        Self {
            kind: DeserializationErrorKind::ScyllaDecodeFailed { source },
            location: DeserializationErrorLocation::default(),
        }
    }

    pub(crate) fn python_conversion_failed(source: pyo3::PyErr) -> Self {
        Self {
            kind: DeserializationErrorKind::PythonConversionFailed {
                source: Box::new(source),
            },
            location: DeserializationErrorLocation::default(),
        }
    }

    pub(crate) fn read_adapter_failed(source: pyo3::PyErr) -> Self {
        Self {
            kind: DeserializationErrorKind::ReadAdapterFailed {
                source: Box::new(source),
            },
            location: DeserializationErrorLocation::default(),
        }
    }

    /* Column setters */

    pub(crate) fn at_column_name(mut self, name: impl Into<Box<str>>) -> Self {
        self.location.column_name = Some(name.into());
        self
    }

    pub(crate) fn at_column_index(mut self, index: usize) -> Self {
        self.location.column_index = Some(index);
        self
    }

    /* Inner path pushers (nesting) */

    fn push_inner(&mut self, segment: InnerSegment) {
        let mut v = self.location.inner.to_vec();
        v.push(segment);
        self.location.inner = v.into_boxed_slice();
    }

    pub(crate) fn in_sequence_index(mut self, index: usize) -> Self {
        self.push_inner(InnerSegment::SequenceIndex(index));
        self
    }

    pub(crate) fn in_map_index(mut self, index: usize) -> Self {
        self.push_inner(InnerSegment::MapIndex(index));
        self
    }

    pub(crate) fn in_tuple_index(mut self, index: usize) -> Self {
        self.push_inner(InnerSegment::TupleIndex(index));
        self
    }

    pub(crate) fn in_udt_field(mut self, field: impl Into<Box<str>>) -> Self {
        self.push_inner(InnerSegment::UdtField(field.into()));
        self
    }

    pub(crate) fn in_vector_index(mut self, index: usize) -> Self {
        self.push_inner(InnerSegment::VectorIndex(index));
        self
    }
}

/// Attaches `column_name`, `column_index` and `inner_path` to the Python exception; each is `None` when unknown.
fn attach_location_attrs(
    py: Python<'_>,
    err: &Bound<'_, pyo3::exceptions::PyBaseException>,
    location: &DeserializationErrorLocation,
) {
    let _ = match &location.column_name {
        Some(col_name) => err.setattr(intern!(py, "column_name"), &**col_name),
        None => err.setattr(intern!(py, "column_name"), py.None()),
    };

    let _ = match location.column_index {
        Some(col_index) => err.setattr(intern!(py, "column_index"), col_index),
        None => err.setattr(intern!(py, "column_index"), py.None()),
    };

    let _ = if location.inner.is_empty() {
        err.setattr(intern!(py, "inner_path"), py.None())
    } else {
        let inner_path: Vec<String> = location.inner.iter().map(InnerSegment::to_string).collect();
        err.setattr(intern!(py, "inner_path"), inner_path)
    };
}

impl From<DriverDeserializationError> for PyErr {
    fn from(e: DriverDeserializationError) -> PyErr {
        let message = e.to_string();
        let (err, cause) = match e.kind {
            DeserializationErrorKind::UnsupportedType { .. } => {
                (UnsupportedTypeDeserializationError::new_err(message), None)
            }
            DeserializationErrorKind::ScyllaDecodeFailed { .. } => {
                (DeserializeFailedError::new_err(message), None)
            }
            DeserializationErrorKind::PythonConversionFailed { source } => {
                (DeserializeFailedError::new_err(message), Some(*source))
            }
            DeserializationErrorKind::ReadAdapterFailed { source } => {
                (ReadAdapterError::new_err(message), Some(*source))
            }
        };

        Python::attach(|py| {
            if let Some(cause) = cause {
                err.set_cause(py, Some(cause));
            }
            attach_location_attrs(py, err.value(py), &e.location);
        });

        err
    }
}
