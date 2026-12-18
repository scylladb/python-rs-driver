use crate::adapters::Adapters;
use crate::adapters::resolved::ResolvedAdapters;
use crate::core::results::columns;
use crate::deserialize::error::{DriverDeserializationError, DriverRowIterationError};
use crate::deserialize::row_factory::{PyRowFactory, RowBuilder};
use crate::deserialize::value::{PyDeserializeValue, PyDeserializedValue};
use pyo3::sync::MutexExt;
use pyo3::{Py, PyAny, PyResult, Python};
use scylla::deserialize::FrameSlice;
use scylla::deserialize::row::ColumnIterator;
use scylla::frame::response::result::ColumnSpec;
use scylla::response::query_result::QueryResult;
use scylla_cql_core::deserialize::result::RawRowIterator;
use stable_deref_trait::StableDeref;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use yoke::{Yoke, Yokeable};

/// How the rows of each page of one request become Python objects.
#[derive(Clone)]
pub(crate) struct RowReader {
    factory: PyRowFactory,
    adapters: Arc<Adapters>,
    /// Shared by all clones, because they read pages of the same request.
    last: Arc<Mutex<Option<LastResolved>>>,
}

/// The last page of a request, with the rows resolved against its columns.
struct LastResolved {
    /// Holds the columns to compare the next page with. While it is alive, no other page can get
    /// the same address for its columns.
    query_result: Arc<QueryResult>,
    rows: Arc<ResolvedRows>,
}

impl LastResolved {
    /// Whether a page with these columns can reuse the rows resolved for the last page.
    fn reusable_for(&self, specs: &[ColumnSpec<'_>]) -> bool {
        let Some(last) = columns(&self.query_result) else {
            return false;
        };

        // Pages of a prepared statement share its metadata, so the address is enough.
        std::ptr::eq(last, specs) || last == specs
    }
}

impl RowReader {
    pub(crate) fn new(factory: PyRowFactory, adapters: Arc<Adapters>) -> Self {
        Self {
            factory,
            adapters,
            last: Arc::default(),
        }
    }

    pub(crate) fn factory(&self) -> &PyRowFactory {
        &self.factory
    }

    /// Resolves the rows of a page again only if its columns differ from the last page's.
    fn resolve(
        &self,
        py: Python<'_>,
        query_result: &Arc<QueryResult>,
        specs: &[ColumnSpec<'_>],
    ) -> PyResult<Arc<ResolvedRows>> {
        if let Some(rows) = self.last_rows(py, specs) {
            return Ok(rows);
        }

        let rows = Arc::new(ResolvedRows::resolve(py, specs, self)?);
        let last = LastResolved {
            query_result: Arc::clone(query_result),
            rows: Arc::clone(&rows),
        };

        // Dropped after the lock is released, because dropping it can run Python code.
        let _previous = self.last.lock_py_attached(py).unwrap().replace(last);

        Ok(rows)
    }

    fn last_rows(&self, py: Python<'_>, specs: &[ColumnSpec<'_>]) -> Option<Arc<ResolvedRows>> {
        let last = self.last.lock_py_attached(py).unwrap();
        match last.as_ref() {
            Some(last) if last.reusable_for(specs) => Some(Arc::clone(&last.rows)),
            _ => None,
        }
    }
}

/// The row builder and the read adapters, resolved against the columns of a page.
pub(crate) struct ResolvedRows {
    builder: RowBuilder,
    adapters: ResolvedAdapters,
}

impl ResolvedRows {
    fn resolve(py: Python<'_>, specs: &[ColumnSpec<'_>], reader: &RowReader) -> PyResult<Self> {
        Ok(Self {
            builder: RowBuilder::resolve(py, &reader.factory, specs)?,
            adapters: ResolvedAdapters::resolve(py, specs, &reader.adapters),
        })
    }
}

/// A page together with the row builder and the read adapters resolved against its columns.
#[derive(Clone)]
pub(crate) enum ResolvedPage {
    Rows {
        query_result: Arc<QueryResult>,
        resolved: Arc<ResolvedRows>,
    },
    NonRows(Arc<QueryResult>),
}

impl ResolvedPage {
    pub(crate) fn new(
        py: Python<'_>,
        query_result: Arc<QueryResult>,
        reader: &RowReader,
    ) -> PyResult<Self> {
        let Some(specs) = columns(&query_result) else {
            return Ok(Self::NonRows(query_result));
        };
        let resolved = reader.resolve(py, &query_result, specs)?;

        Ok(Self::Rows {
            query_result,
            resolved,
        })
    }

    pub(crate) fn query_result(&self) -> &QueryResult {
        match self {
            Self::Rows { query_result, .. } | Self::NonRows(query_result) => query_result,
        }
    }
}

/// Determines how to iterate over query results based on result type.
///
/// Dispatches to either row iteration or handles non-row results.
pub(crate) enum RowsIteratorKind {
    Rows {
        rows: PageRowIterator,
        resolved: Arc<ResolvedRows>,
    },
    NonRows,
}

impl RowsIteratorKind {
    pub(crate) fn new(page: ResolvedPage) -> Self {
        match page {
            ResolvedPage::Rows {
                query_result,
                resolved,
            } => RowsIteratorKind::Rows {
                rows: PageRowIterator::new(query_result),
                resolved,
            },
            ResolvedPage::NonRows(_) => RowsIteratorKind::NonRows,
        }
    }

    /// Switches to the next page, resolving the row builder and the read adapters against its columns.
    pub(crate) fn update(
        &mut self,
        py: Python,
        query_result: Arc<QueryResult>,
        reader: &RowReader,
    ) -> PyResult<()> {
        *self = Self::new(ResolvedPage::new(py, query_result, reader)?);
        Ok(())
    }

    pub(crate) fn next(
        &mut self,
        py: Python<'_>,
    ) -> Option<Result<Py<PyAny>, DriverRowIterationError>> {
        let RowsIteratorKind::Rows { rows, resolved } = self else {
            return None;
        };

        rows.next_row(py, &resolved.builder, &resolved.adapters)
    }
}

/// Iterator over the rows of a single page.
///
/// The iterators borrow directly from the underlying frame, so they are held in
/// a yoke together with the buffer they point into.
pub(crate) struct PageRowIterator {
    yoked: Yoke<PageRows<'static>, QueryResultCart>,
}

impl PageRowIterator {
    /// Only for the `query_result` of a [`ResolvedPage::Rows`].
    fn new(query_result: Arc<QueryResult>) -> Self {
        let yoked = Yoke::attach_to_cart(QueryResultCart(query_result), |cart| {
            let raw_rows_with_metadata = cart
                .deserialized_metadata_and_rows()
                .expect("ResolvedPage::Rows only holds a page that carries rows");
            let frame_slice = FrameSlice::new(raw_rows_with_metadata.raw_rows());

            PageRows {
                rows: RawRowIterator::new(
                    raw_rows_with_metadata.rows_count(),
                    raw_rows_with_metadata.metadata().col_specs(),
                    frame_slice,
                ),
                columns: None,
            }
        });

        Self { yoked }
    }

    fn next_row(
        &mut self,
        py: Python<'_>,
        builder: &RowBuilder,
        adapters: &ResolvedAdapters,
    ) -> Option<Result<Py<PyAny>, DriverRowIterationError>> {
        if let Err(err) = self.advance()? {
            return Some(Err(DriverRowIterationError::Deserialization(err)));
        }

        let columns = self
            .yoked
            .get()
            .columns
            .clone()
            .expect("advance() stores the column iterator whenever it reports a row");

        Some(builder.build(py, ColumnDeserializer::new(py, columns, adapters)))
    }

    fn advance(&mut self) -> Option<Result<(), DriverDeserializationError>> {
        self.yoked.with_mut_return(|page| match page.rows.next()? {
            Ok(columns) => {
                page.columns = Some(columns);
                Some(Ok(()))
            }
            Err(err) => Some(Err(DriverDeserializationError::scylla_decode_failed(err))),
        })
    }
}

/// Stable cart holding deserialized metadata and raw row data.
///
/// This type exists solely to serve as a `StableDeref` cart for `Yoke`.
struct QueryResultCart(Arc<QueryResult>);

impl Deref for QueryResultCart {
    type Target = QueryResult;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

unsafe impl StableDeref for QueryResultCart {}

#[derive(Yokeable)]
pub(crate) struct PageRows<'a> {
    rows: RawRowIterator<'a, 'a>,
    columns: Option<ColumnIterator<'a, 'a>>,
}

/// The columns of a single row, deserialized to Python objects as they are
/// consumed.
pub(crate) struct ColumnDeserializer<'a, 'py> {
    columns: ColumnIterator<'a, 'a>,
    adapters: &'a ResolvedAdapters,
    py: Python<'py>,
}

impl<'a, 'py> ColumnDeserializer<'a, 'py> {
    pub(crate) fn new(
        py: Python<'py>,
        columns: ColumnIterator<'a, 'a>,
        adapters: &'a ResolvedAdapters,
    ) -> Self {
        Self {
            columns,
            adapters,
            py,
        }
    }
}

impl Iterator for ColumnDeserializer<'_, '_> {
    type Item = Result<PyDeserializedValue, DriverRowIterationError>;

    // Without it, each value returns the large result enum through memory.
    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        let column = match self.columns.next()? {
            Ok(column) => column,
            Err(err) => {
                return Some(Err(
                    DriverDeserializationError::scylla_decode_failed(err).into()
                ));
            }
        };

        Some(
            PyDeserializedValue::deserialize_py(
                column.spec.typ(),
                column.slice,
                self.py,
                self.adapters.get(column.index),
            )
            .map_err(|err| {
                err.at_column_name(column.spec.name())
                    .at_column_index(column.index)
                    .into()
            }),
        )
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.columns.size_hint()
    }
}

impl ExactSizeIterator for ColumnDeserializer<'_, '_> {}
