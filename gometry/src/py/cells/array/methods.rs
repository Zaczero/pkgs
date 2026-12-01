use super::*;

frozen_pymethods! {
impl PyCellArray {
    // NEP 13: opt out of numpy ufunc dispatch — cell ids are opaque keys, not
    // numbers to broadcast over.
    #[classattr]
    #[expect(non_upper_case_globals, reason = "Python dunder name")]
    const __array_ufunc__: Option<Py<PyAny>> = None;

    /// Construct a cell array from typed cells, ids, or tokens.
    ///
    /// The grid is inferred from a typed cell when ``type=None``. H3, S2, and
    /// Tile ids and any grid's tokens may accompany a typed cell from the same
    /// grid; Geohash cells accept tokens, not integer ids. Supply ``type=`` for
    /// raw-only values, numeric arrays or buffers, empty input, or input
    /// containing only ``None``. Wrap a single cell or supported id in an
    /// iterable; a bare token string is ambiguous, so wrap one token in a
    /// one-item iterable.
    ///
    /// Parameters
    /// ----------
    /// values : iterable, numpy.ndarray, or buffer
    ///     Typed cells and ``None``; raw ids for H3/S2/Tile and string tokens
    ///     are accepted when the grid can be inferred. Iterables are consumed
    ///     in input order.
    /// type : type
    ///     One of the native ``H3Cell``, ``S2Cell``, ``Tile``, or
    ///     ``GeohashCell`` classes, required when the grid cannot be inferred.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///     An immutable array in input order; ``None`` entries remain missing
    ///     rows.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If the grid cannot be inferred, ``type`` is unsupported, or a value
    ///     does not match the selected grid.
    /// ParseError
    ///     If an id or token is invalid for the selected grid.
    #[new]
    #[pyo3(signature = (values, *, r#type=None))]
    fn new(
        values: &Bound<'_, PyAny>,
        r#type: Option<&Bound<'_, PyType>>,
    ) -> PyResult<Self> {
        let (kind, collected) = if let Some(cell_type) = r#type {
            let kind = grid_kind_from_type(cell_type)?;
            (kind, collect_ids(values, kind)?)
        } else {
            collect_inferred_ids(values)?
        };
        let storage = CellStorage::new(kind, collected.ids, collected.missing);
        Ok(Self {
            storage,
            selection: RowSelection::Identity,
        })
    }

    /// ``sys.getsizeof`` support: Python's allocation base plus this array's logical
    /// ``uint64`` id payload, missing flags, and any row-selection map. Shared
    /// backing buffers are estimated from the selected view, not the full
    /// parent allocation.
    ///
    /// Raises
    /// ------
    /// OverflowError
    ///     If the reported size exceeds Python's platform integer range.
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<isize> {
        python_sizeof(slf.py(), slf.as_any(), slf.borrow().heap_bytes())
    }

    /// Grid-system token for the stored cell type.
    ///
    /// Returns
    /// -------
    /// str
    #[getter]
    const fn grid(&self) -> &'static str {
        self.kind().token()
    }

    /// Logical id payload in bytes (`len * 8`).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "the u64 id column length is bounded by Vec layout, so its logical byte length fits usize"
    )]
    fn nbytes(&self) -> usize {
        self.len() * size_of::<u64>()
    }

    /// Number of cells.
    ///
    /// Returns
    /// -------
    /// int
    fn __len__(&self) -> usize {
        self.len()
    }

    /// ``False`` only when the array is empty.
    ///
    /// Returns
    /// -------
    /// bool
    fn __bool__(&self) -> bool {
        self.len() != 0
    }

    /// Select cells by integer-like scalar, slice, or fancy index.
    ///
    /// An ``int``, object implementing ``__index__``, or zero-dimensional
    /// integer ndarray returns one cell object or ``None`` for a missing row.
    /// A ``slice``, integer sequence, one-dimensional integer ndarray, or
    /// boolean mask returns a ``CellArray`` of the same cell kind. Boolean
    /// scalars and NumPy index arrays with rank above one raise ``TypeError``.
    ///
    /// Returns
    /// -------
    /// Cell, None, or CellArray
    fn __getitem__(&self, py: Python<'_>, index: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        array_getitem(self, py, index)
    }

    /// Iterate cells in row order.
    ///
    /// Returns
    /// -------
    /// iterator of Cell
    fn __iter__(&self) -> PyCellArrayIter {
        PyCellArrayIter::new(self.clone(), false)
    }

    /// Iterate cells in reverse row order.
    ///
    /// Returns
    /// -------
    /// iterator of Cell
    fn __reversed__(&self) -> PyCellArrayIter {
        PyCellArrayIter::new(self.clone(), true)
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> Py<PyAny> {
        let Ok(other) = other.extract::<PyRef<Self>>() else {
            return py.NotImplemented();
        };
        if self.kind() != other.kind() || self.len() != other.len() {
            return crate::broadcast::py_bool(py, false);
        }
        if self.len() == 0 {
            return crate::broadcast::py_bool(py, true);
        }
        let this = self;
        let other = &*other;
        crate::broadcast::py_bool(py, py.detach(|| this.logical_eq(other)))
    }

    fn __hash__(&self, py: Python<'_>) -> u64 {
        use std::hash::{Hash as _, Hasher as _};
        py.detach(|| {
            let mut hasher = crate::collections::python_hasher();
            self.kind().token().hash(&mut hasher);
            self.len().hash(&mut hasher);
            for row in 0..self.len() {
                let missing = self.is_row_missing(row);
                missing.hash(&mut hasher);
                if !missing {
                    self.id_at(row).hash(&mut hasher);
                }
            }
            hasher.finish()
        })
    }

    /// Per-row missing mask as a read-only boolean NumPy array.
    ///
    /// Bulk cell factories set a missing row when the corresponding geometry
    /// was missing; dense constructions return all-``False``.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray of bool
    #[getter]
    fn is_missing<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, numpy::PyArray1<bool>>> {
        if self.storage.missing.is_none() {
            return Ok(false_bool_array(py, self.len())?
                .into_bound(py)
                .cast_into()?);
        }
        let missing = py.detach(|| {
            (0..self.len())
                .map(|row| self.is_row_missing(row))
                .collect()
        });
        Ok(bool_array(py, missing)?.into_bound(py).cast_into()?)
    }

    pub(crate) fn __repr__(&self) -> String {
        format!("<CellArray[{}] len={}>", self.kind().class_name(), self.len())
    }

    /// Bounded HTML preview of the cell array for Jupyter notebooks.
    ///
    /// Renders an SVG thumbnail grid for the first 12 cells (without
    /// materializing polygons for the rest of the array).
    pub(crate) fn _repr_html_(&self, py: Python<'_>) -> PyResult<String> {
        const PREVIEW: usize = 12;
        let total = self.len();
        let shown = total.min(PREVIEW);
        let head = self.logical_row_range(0..shown);
        let polygons = head.polygon(py)?;
        let rows = polygons.row_operation();
        let mut cells = String::new();
        for row in rows.rows_with_missing(|| ()) {
            let svg = match row {
                crate::array::ArrayRow::Missing { .. } => {
                    "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"gometry-geom\" width=\"120\" height=\"80\" viewBox=\"0 0 120 80\">\
                     <rect x=\"1\" y=\"1\" width=\"118\" height=\"78\" rx=\"4\" fill=\"rgba(128,128,128,0.12)\" stroke=\"rgba(128,128,128,0.35)\"/>\
                     <text x=\"60\" y=\"44\" text-anchor=\"middle\" font-size=\"13\" font-family=\"system-ui,sans-serif\" fill=\"currentColor\" opacity=\"0.65\">missing</text>\
                     </svg>".to_owned()
                },
                crate::array::ArrayRow::Present(row) => {
                    row.row().with_shape(crate::render::render_shape_svg)??
                },
            };
            std::fmt::Write::write_fmt(
                &mut cells,
                format_args!(
                    "<div style=\"display:inline-flex;align-items:center;justify-content:center;\
                     margin:3px;padding:4px;border:1px solid rgba(128,128,128,0.22);\
                     border-radius:4px;max-width:120px;max-height:120px;overflow:hidden\">{svg}</div>"
                ),
            )
            .expect("writing to String cannot fail");
        }
        let header = crate::render::html_text_escape(&self.__repr__());
        let suffix = if total > PREVIEW {
            format!(" (showing first {PREVIEW})")
        } else {
            String::new()
        };
        Ok(format!(
            "<div class=\"gometry-cell-array\" style=\"font-family:system-ui,sans-serif;font-size:13px\">\
             <div style=\"margin-bottom:4px;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;\
             opacity:0.85\">{header}{suffix}</div>\
             <div style=\"display:flex;flex-wrap:wrap;align-items:center\">{cells}</div></div>"
        ))
    }
}
}
