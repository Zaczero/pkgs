use crate::Space;
use crate::py::errors::{
    GeometryError, note_array_geometry_type_got, note_scalar_geometry_type_got,
};
use crate::py::list_array::ListArray;
use crate::py::methods::unary_constructive_methods::{
    Bound, PyAny, PyGeometry, PyGeometryArray, PyResult, Python, pymethods,
};
use crate::py::metric::parse_metric;
use crate::py::support::{TriangulationMethod, VoronoiOutput, point_site_metric_selection};

#[pymethods]
impl PyGeometry {
    #[doc = doc_triangulate!(scalar)]
    #[pyo3(
        signature = (*, method, metric = None, tolerance = None, min_angle = None, max_area = None)
    )]
    pub fn triangulate(
        &self,
        py: Python<'_>,
        method: TriangulationMethod,
        metric: Option<&Bound<'_, PyAny>>,
        tolerance: Option<&Bound<'_, PyAny>>,
        min_angle: Option<&Bound<'_, PyAny>>,
        max_area: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyGeometryArray> {
        self.reject_curves("triangulate")?;
        admit_site_tolerance(method, tolerance)?;
        let selection = triangulation_selection(&self.frame, method, parse_metric(metric)?)?;
        match method {
            TriangulationMethod::Earcut => {
                require_plain_triangulation_options(min_angle, max_area)?;
                self.polygon_triangles_impl(py, selection)
            },
            TriangulationMethod::Delaunay => {
                require_plain_triangulation_options(min_angle, max_area)?;
                self.delaunay_triangles_impl(py, selection)
            },
            TriangulationMethod::Constrained => {
                self.constrained_delaunay_triangles_impl(py, min_angle, max_area, selection)
            },
        }
        .map_err(|err| note_scalar_geometry_type_got(err, self))
    }
    #[doc = doc_sample_points!(scalar)]
    #[pyo3(signature = (count, *, seed = None, metric = None))]
    pub fn sample_points(
        &self,
        py: Python<'_>,
        count: &Bound<'_, PyAny>,
        seed: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyGeometryArray> {
        self.reject_curves("sample_points")?;
        self.sample_points_impl(py, count, seed, parse_metric(metric)?)
    }
    #[doc = doc_voronoi!(scalar)]
    #[pyo3(
        signature = (*, output = VoronoiOutput::Polygons, tolerance = None, metric = None, clip = None),
        text_signature = "($self, *, output='polygons', tolerance=None, metric=None, clip=None)"
    )]
    pub fn voronoi(
        &self,
        py: Python<'_>,
        output: VoronoiOutput,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        clip: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyGeometryArray> {
        self.reject_curves("voronoi")?;
        self.voronoi_impl(
            py,
            output,
            site_tolerance(tolerance)?,
            parse_metric(metric)?,
            clip,
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_triangulate!(array)]
    #[pyo3(
        signature = (*, method, metric = None, tolerance = None, min_angle = None, max_area = None)
    )]
    pub fn triangulate(
        &self,
        py: Python<'_>,
        method: TriangulationMethod,
        metric: Option<&Bound<'_, PyAny>>,
        tolerance: Option<&Bound<'_, PyAny>>,
        min_angle: Option<&Bound<'_, PyAny>>,
        max_area: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ListArray> {
        self.reject_curves("triangulate")?;
        admit_site_tolerance(method, tolerance)?;
        let selection = triangulation_selection(&self.frame, method, parse_metric(metric)?)?;
        match method {
            TriangulationMethod::Earcut => {
                require_plain_triangulation_options(min_angle, max_area)?;
                self.polygon_triangles_impl(py, selection)
            },
            TriangulationMethod::Delaunay => {
                require_plain_triangulation_options(min_angle, max_area)?;
                self.delaunay_triangles_impl(py, selection)
            },
            TriangulationMethod::Constrained => {
                self.constrained_delaunay_triangles_impl(py, min_angle, max_area, selection)
            },
        }
        .map_err(|err| note_array_geometry_type_got(err, self))
    }
    #[doc = doc_sample_points!(array)]
    #[pyo3(signature = (count, *, seed = None, metric = None))]
    pub fn sample_points(
        &self,
        count: &Bound<'_, PyAny>,
        seed: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ListArray> {
        self.reject_curves("sample_points")?;
        self.sample_points_impl(count, seed, parse_metric(metric)?)
    }
    #[doc = doc_voronoi!(array)]
    #[pyo3(
        signature = (*, output = VoronoiOutput::Polygons, tolerance = None, metric = None, clip = None),
        text_signature = "($self, *, output='polygons', tolerance=None, metric=None, clip=None)"
    )]
    pub fn voronoi(
        &self,
        py: Python<'_>,
        output: VoronoiOutput,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        clip: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ListArray> {
        self.reject_curves("voronoi")?;
        self.voronoi_impl(
            py,
            output,
            site_tolerance(tolerance)?,
            parse_metric(metric)?,
            clip,
        )
    }
}

/// Direct site triangles use the source-conditioned owner's full numerical
/// precision for every target; their original corners need no tessellation.
fn admit_site_tolerance(
    method: TriangulationMethod,
    tolerance: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    if let Some(tolerance) = tolerance {
        if method != TriangulationMethod::Delaunay {
            return Err(GeometryError::new_err(
                "tolerance is only valid with method='delaunay'",
            ));
        }
        site_tolerance(Some(tolerance))?;
    }
    Ok(())
}

/// Admit supplied site accuracy in its public units, leaving the default unresolved.
fn site_tolerance(value: Option<&Bound<'_, PyAny>>) -> PyResult<Option<crate::NonNegative>> {
    value
        .map(|value| {
            Ok(crate::NonNegative::try_new(
                "tolerance",
                crate::boundary::f64_required("tolerance", value)?,
            )?)
        })
        .transpose()
}

fn require_plain_triangulation_options(
    min_angle: Option<&Bound<'_, PyAny>>,
    max_area: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    if min_angle.is_some() || max_area.is_some() {
        return Err(GeometryError::new_err(
            "min_angle and max_area require method='constrained'",
        ));
    }
    Ok(())
}

/// Resolve model-defined defaults at the geometry boundary before the shared
/// metric resolver admits the operation's CRS and selected surface.
fn triangulation_selection(
    space: &Space,
    method: TriangulationMethod,
    selection: crate::crs::MetricSelection,
) -> PyResult<crate::crs::MetricSelection> {
    if method == TriangulationMethod::Delaunay {
        return point_site_metric_selection(space, selection, "Delaunay");
    }

    Ok(selection)
}
