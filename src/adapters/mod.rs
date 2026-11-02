//! Adapters that convert values of user types when the driver writes or reads them.

mod error;
mod read_key;
pub(crate) mod resolved;

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ptr;
use std::sync::Mutex;

use hashbrown::Equivalent;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::PyType;
use scylla::frame::response::result::ColumnType;

use read_key::ReadKey;

type WriterMap = HashMap<TypeKey, Py<PyAny>>;

/// UDT classes by (keyspace, UDT name).
type UdtClassMap = hashbrown::HashMap<(String, String), Py<PyType>>;

/// A borrowed (keyspace, UDT name) key, so a lookup does not allocate.
#[derive(Hash)]
struct UdtKeyRef<'a>(&'a str, &'a str);

impl Equivalent<(String, String)> for UdtKeyRef<'_> {
    fn equivalent(&self, key: &(String, String)) -> bool {
        self.0 == key.0 && self.1 == key.1
    }
}

/// A Python type, compared by identity. The key owns the type, so its address stays valid.
#[derive(Debug, Clone)]
struct TypeKey(Py<PyType>);

impl TypeKey {
    fn new(typ: Bound<'_, PyType>) -> Self {
        Self(typ.unbind())
    }
}

impl PartialEq for TypeKey {
    fn eq(&self, other: &Self) -> bool {
        ptr::eq(self.0.as_ptr(), other.0.as_ptr())
    }
}

impl Eq for TypeKey {}

impl Hash for TypeKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        ptr::hash(self.0.as_ptr(), state);
    }
}

/// The Python `Adapters` registry. A session copies it when it connects.
#[pyclass(module = "scylla.adapters", name = "Adapters", frozen)]
pub(crate) struct PyAdapters {
    registry: Mutex<Adapters>,
}

#[pymethods]
impl PyAdapters {
    #[new]
    fn new() -> Self {
        Self {
            registry: Mutex::default(),
        }
    }

    fn register_writer(
        &self,
        py: Python<'_>,
        cls: Bound<'_, PyType>,
        adapter: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if !adapter.is_callable() {
            return Err(PyTypeError::new_err("The adapter must be callable."));
        }
        self.registry
            .lock_py_attached(py)
            .unwrap()
            .writers
            .insert(TypeKey::new(cls), adapter.unbind());
        Ok(())
    }

    fn register_reader(
        &self,
        py: Python<'_>,
        cql_type: ReadKey,
        reader: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if !reader.is_callable() {
            return Err(PyTypeError::new_err("The reader must be callable."));
        }
        let readers = &mut self.registry.lock_py_attached(py).unwrap().readers;
        match readers.iter_mut().find(|(key, _)| *key == cql_type) {
            Some((_, existing)) => *existing = reader.unbind(),
            None => readers.push((cql_type, reader.unbind())),
        }
        Ok(())
    }

    fn register_udt(&self, py: Python<'_>, keyspace: String, name: String, cls: Bound<'_, PyType>) {
        self.registry
            .lock_py_attached(py)
            .unwrap()
            .udt_classes
            .insert((keyspace, name), cls.unbind());
    }
}

impl PyAdapters {
    /// Copies the registry, so later changes do not reach a connected session.
    pub(crate) fn snapshot(&self, py: Python<'_>) -> Adapters {
        // Cloning a `Py` is safe here: `py` shows that this thread is attached to Python.
        self.registry.lock_py_attached(py).unwrap().clone()
    }
}

/// The adapters registered for each Python type.
#[derive(Debug, Default, Clone)]
pub(crate) struct Adapters {
    writers: WriterMap,
    /// Searched once per column of a page. We expect users to register few readers.
    /// A map indexed by type would need a lot of complex code, probably for no gain.
    /// If profiling shows a cost here, change it to a map.
    readers: Vec<(ReadKey, Py<PyAny>)>,
    udt_classes: UdtClassMap,
}

impl Adapters {
    fn writer_for_type<'py>(
        &self,
        py: Python<'py>,
        typ: &Bound<'py, PyType>,
    ) -> Option<Bound<'py, PyAny>> {
        self.writers
            .get(&TypeKey::new(typ.clone()))
            .map(|adapter| adapter.bind(py).clone())
    }

    /// The writer for the type of `value`, else for its nearest base class.
    pub(crate) fn writer_for<'py>(&self, value: &Bound<'py, PyAny>) -> Option<Bound<'py, PyAny>> {
        if self.writers.is_empty() {
            return None;
        }
        let py = value.py();
        let typ = value.get_type();

        self.writer_for_type(py, &typ).or_else(|| {
            typ.mro()
                .iter()
                .skip(1)
                .find_map(|base| self.writer_for_type(py, base.cast::<PyType>().ok()?))
        })
    }

    /// The class registered for the UDT `name` in `keyspace`.
    pub(crate) fn udt_class(&self, keyspace: &str, name: &str) -> Option<&Py<PyType>> {
        self.udt_classes.get(&UdtKeyRef(keyspace, name))
    }

    /// The reader with the most specific key that matches `typ`.
    #[expect(dead_code)]
    fn reader_for(&self, typ: &ColumnType<'_>) -> Option<&Py<PyAny>> {
        self.readers
            .iter()
            .filter(|(key, _)| key.matches(typ))
            .max_by(|(a, _), (b, _)| a.cmp_specificity(b))
            .map(|(_, reader)| reader)
    }

    /// Whether reading a value can need more than its built-in deserialization.
    pub(crate) fn has_read_adapters(&self) -> bool {
        !self.readers.is_empty() || !self.udt_classes.is_empty()
    }
}

#[pymodule]
pub(crate) fn adapters(_py: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyAdapters>()?;
    Ok(())
}
