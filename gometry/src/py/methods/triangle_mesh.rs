//! Publish planar faces and unclosed source outlines together. Indices name
//! occurrences in this export, not deduplicated XY keys or packed storage rows.
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;

use crate::array::ArrayRow;
use crate::error::{BatchResult, Result};
use crate::geometry::space::GeometryModel;
use crate::geometry::storage::packed_columns::PackedColumns;
use crate::geometry::storage::{
    RowSelectionRef, packed_polygons_coord_len, packed_polygons_ring_len,
};
use crate::geometry::{
    CoordinateAxes, ExpansionBudget, HasM, HasZ, MultiMember, Polygon, Polygonal, Shape,
    TriangleMeshMethod,
};
use crate::py::classes::coordinate_methods::interleave_column_slices;
use crate::py::errors::{
    GeometryError, note_array_geometry_type_got, note_scalar_geometry_type_got,
};
use crate::py::numpy::{bool_array, int64_array, numeric_matrix};
use crate::{PyGeometry, PyGeometryArray, Space};

struct Mesh {
    axes: CoordinateAxes,
    vertices: Vec<f64>,
    triangles: Vec<i64>,
    ring_offsets: Vec<i64>,
    polygon_offsets: Vec<i64>,
    geometry_offsets: Vec<i64>,
    triangle_offsets: Vec<i64>,
    missing: Vec<bool>,
}

impl Mesh {
    fn new(axes: CoordinateAxes, rows: usize, columns: Option<PackedColumns<'_>>) -> Self {
        // Identity and window selections expose both counts in constant time.
        // A gather can repeat large polygons; grow with the rows actually visited.
        let (ordinates, rings) = if let Some(PackedColumns::Polygons(polygons)) = columns
            && !matches!(polygons.selection(), RowSelectionRef::Gather(_))
        {
            let offsets = polygons.polygon_offsets();
            let selection = polygons.selection();
            let rings = packed_polygons_ring_len(offsets, selection);
            let closed = packed_polygons_coord_len(polygons.ring_offsets(), offsets, selection);
            let ordinates = closed
                .saturating_sub(rings)
                .checked_mul(axes.dimension())
                .unwrap_or_default();
            (ordinates, rings)
        } else {
            (0, 0)
        };
        let offsets = |count: usize| {
            let mut offsets = Vec::with_capacity(count.saturating_add(1));
            offsets.push(0);
            offsets
        };
        Self {
            axes,
            vertices: Vec::with_capacity(ordinates),
            triangles: Vec::new(),
            ring_offsets: offsets(rings),
            polygon_offsets: offsets(rows),
            geometry_offsets: offsets(rows),
            triangle_offsets: offsets(rows),
            missing: Vec::with_capacity(rows),
        }
    }

    const fn vertex_count(&self) -> usize {
        self.vertices
            .len()
            .checked_div(self.axes.dimension())
            .expect("coordinate layouts have at least two axes")
    }

    fn polygon(&mut self, member: MultiMember<&Polygon>) {
        const fn open_column(column: &[f64]) -> &[f64] {
            column.split_last().expect("a ring is closed").1
        }

        if let MultiMember::Value(polygon) = member {
            for ring in polygon.rings() {
                let coords = ring.coords();
                interleave_column_slices(
                    open_column(coords.xs()),
                    open_column(coords.ys()),
                    coords.zs().map(open_column),
                    coords.ms().map(open_column),
                    self.axes,
                    f64::NAN,
                    &mut self.vertices,
                );
                self.ring_offsets.push(self.vertex_count() as i64);
            }
        }
        self.polygon_offsets
            .push(self.ring_offsets.len().wrapping_sub(1) as i64);
    }

    fn append(&mut self, shape: &Shape, method: TriangleMeshMethod) -> Result<()> {
        let mut budget = ExpansionBudget::new("triangle_mesh", "method");
        shape.append_triangle_indices(
            method,
            self.vertex_count(),
            &mut self.triangles,
            &mut budget,
        )?;
        match shape
            .polygonal()
            .expect("triangle indices require polygonal input")
        {
            Polygonal::Empty => {},
            Polygonal::Polygon(polygon) => self.polygon(MultiMember::Value(polygon)),
            Polygonal::MultiPolygon(polygons) => {
                for member in polygons.members_with_values() {
                    self.polygon(member);
                }
            },
        }
        self.finish_row(false);
        Ok(())
    }

    fn finish_row(&mut self, missing: bool) {
        self.geometry_offsets
            .push(self.polygon_offsets.len().wrapping_sub(1) as i64);
        self.triangle_offsets
            .push((self.triangles.len() / 3) as i64);
        self.missing.push(missing);
    }

    fn publish(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        static TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let vertex_count = self.vertex_count();
        let faces = self.triangles.len() / 3;
        Ok(TYPE
            .import(py, "gometry._types", "TriangleMesh")?
            .call1((
                numeric_matrix(py, self.vertices, vertex_count, self.axes.dimension())?,
                numeric_matrix(py, self.triangles, faces, 3)?,
                int64_array(py, self.ring_offsets)?,
                int64_array(py, self.polygon_offsets)?,
                int64_array(py, self.geometry_offsets)?,
                int64_array(py, self.triangle_offsets)?,
                bool_array(py, self.missing)?,
                self.axes.as_str(),
            ))?
            .unbind())
    }
}

fn require_planar(space: &Space) -> PyResult<()> {
    if space.model() != GeometryModel::Planar {
        return Err(GeometryError::new_err(
            "triangle_mesh requires Planar Space; project the geometry first or use triangulate() to retain geographic edges",
        ));
    }
    Ok(())
}

macro_rules! mesh_doc {
    () => {
        r"Build indexed triangles and outlines for planar polygons.

Use ``triangulate()`` instead for triangle geometries, point sites or
refinement. XY is read literally, even for a geographic CRS. No
projection, snapping, repair or refinement is performed. The vertices keep
source ring order and Z/M columns; only the last closing coordinate of each
ring is omitted. Triangle corners index this vertex matrix across all rows.
The columns use the union of declared axes of present geometries, including
typed empties. Absent ordinates are NaN. No present rows means XY.

Parameters
----------
method : {'auto', 'earcut', 'constrained'}, default 'auto'
    ``'auto'`` chooses per row: Earcut for a hole-free Polygon, constrained
    Delaunay for a Polygon with holes or a MultiPolygon. Explicit Earcut
    triangulates each polygon separately and rejects contacts between its
    rings. Earcut faces can skip repeated or collinear vertices, which stay
    in the outlines. Constrained Delaunay uses the first occurrence of each
    XY in a row, including contacts between polygon parts.

Returns
-------
TriangleMesh
    Fresh NumPy columns with counterclockwise index triples. Offsets group
    triangles and polygons by input row, rings by polygon and vertices by
    ring. A scalar has one row. Missing and empty rows have no triangles;
    only missing rows are marked in ``is_missing``. An explicit empty
    MultiPolygon member keeps its polygon slot but has no rings.

Raises
------
GeometryTypeError
    If a present input is not a Polygon or MultiPolygon, even if empty.
TypeError
    If ``method`` is not a string.
GeometryError
    If the Space is not planar or the method string is unknown.
InvalidGeometryError
    If the selected algorithm cannot triangulate an input polygon.
ResourceLimitError
    If a row exceeds the triangulation budget.

Examples
--------
>>> import gometry as gm
>>> mesh = gm.box(0, 0, 2, 1).triangle_mesh()
>>> mesh.vertices.shape, mesh.triangles.shape
((4, 2), (2, 3))"
    };
}

#[pymethods]
impl PyGeometry {
    #[doc = mesh_doc!()]
    #[pyo3(signature = (*, method = TriangleMeshMethod::Auto), text_signature = "($self, *, method='auto')")]
    pub(crate) fn triangle_mesh(
        &self,
        py: Python<'_>,
        method: TriangleMeshMethod,
    ) -> PyResult<Py<PyAny>> {
        require_planar(&self.frame)?;
        self.reject_curves("triangle_mesh")?;
        let shape = self.shape.shape();
        py.detach(|| -> Result<Mesh> {
            let mut mesh = Mesh::new(shape.axes(), 1, None);
            mesh.append(shape, method)?;
            Ok(mesh)
        })
        .map_err(|error| note_scalar_geometry_type_got(error.into(), self))?
        .publish(py)
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = mesh_doc!()]
    #[pyo3(signature = (*, method = TriangleMeshMethod::Auto), text_signature = "($self, *, method='auto')")]
    pub(crate) fn triangle_mesh(
        &self,
        py: Python<'_>,
        method: TriangleMeshMethod,
    ) -> PyResult<Py<PyAny>> {
        require_planar(&self.frame)?;
        self.reject_curves("triangle_mesh")?;
        py.detach(|| -> BatchResult<Mesh> {
            let axes = CoordinateAxes::new(HasZ(self.has_z()), HasM(self.has_m()));
            let mut mesh = Mesh::new(axes, self.len(), self.packed_columns());
            for row in self.row_operation().rows_with_missing(|| ()) {
                match row {
                    ArrayRow::Missing { .. } => mesh.finish_row(true),
                    ArrayRow::Present(row) => row
                        .row()
                        .try_with_shape(|shape| mesh.append(shape, method))
                        .map_err(|err| (row.logical(), err))?,
                }
            }
            Ok(mesh)
        })
        .map_err(|error| note_array_geometry_type_got(error.into(), self))?
        .publish(py)
    }
}
