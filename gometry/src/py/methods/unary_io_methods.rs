use pyo3::exceptions::PyOverflowError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};

use crate::geometry::space::{WireConvention, validate_wire_convention_space};
use crate::io::SridSelection;
use crate::py::arrow_c::values::OwnedArrowArray;
use crate::py::wire_crs::{output_namespace, parse_wire_convention};
use crate::{GeometryError, PyGeometry, PyGeometryArray, PyValidationReport, RepairMethod};

fn parse_srid_selection(value: Option<&Bound<'_, PyAny>>) -> PyResult<SridSelection> {
    let Some(value) = value else {
        return Ok(SridSelection::Omit);
    };
    if let Ok(value) = value.cast::<PyString>() {
        if value.to_str()? == "auto" {
            return Ok(SridSelection::Auto);
        }
        return Err(GeometryError::new_err(
            "srid must be None, 'auto', or an unsigned 32-bit integer",
        ));
    }
    let integer = crate::py_index_object("srid", value)?;
    let srid = integer
        .extract::<u32>()
        .map_err(|_| PyOverflowError::new_err("srid must be in the unsigned 32-bit range"))?;
    Ok(SridSelection::Explicit(srid))
}

method_doc! {
    doc_to_wkt;
    body: concat!(r"Serialize to Well-Known Text.

", crate::writer_ordinate_policy!(), r#"

Parameters
----------
srid : None, 'auto', or int, default None
    Omit the identifier, select the value's explicit EPSG or PostGIS wire-alias
    code, or emit the supplied destination identifier (including zero).

srids : mapping[int, CRS-like], optional
    Validate an emitted nonzero identifier in this destination namespace
    against the geometry CRS. Under ``postgis_geography``, mapping values
    describe catalog CRSs whose effective payload axes are degrees. Supplying
    a mapping does not change coordinates.

convention : {"left", "smaller", "postgis_geography"}, optional
    Encode geographic polygon boundaries under a declared ring convention.
    ``"left"`` preserves the selected region by orienting each boundary;
    ``"smaller"`` rejects regions the reader would not recover; and
    ``"postgis_geography"`` checks PostGIS's source convention and boundary
    roles. Geographic conventions do not reinterpret Planar values.
"#);
    scalar: r"

Returns
-------
str
    The WKT string.

";
    array: r"

Returns
-------
list of str
    One WKT string per row; missing rows yield ``None``.

";
    tail: r#"
Raises
------
GeometryError
    If the selected region cannot be represented by the requested convention,
    a convention is unsupported or conflicts with the selected Space,
    or the string value of ``srid`` is not ``'auto'``.
InvalidGeometryError
    If ``convention="smaller"`` requires scoring an invalid geographic ring.
CRSError
    If ``convention="postgis_geography"`` requires a non-degree or non-geographic
    payload frame; if ``srid='auto'`` has no supported wire SRID; or if ``srids``
    cannot resolve the emitted identifier or verify a CRS-free value.
CRSMismatchError
    If the destination namespace maps the emitted identifier to a different CRS.
TypeError
    If ``srids`` is not a mapping from integer identifiers to CRS values.
OverflowError
    If ``srid`` is outside the unsigned 32-bit range.

See Also
--------
from_wkt : Parse WKT back into a geometry.

Examples
--------
>>> import gometry as gm
>>> gm.Point(1.5, 2.5).to_wkt()
'POINT (1.5 2.5)'
>>> gm.GeometryArray([gm.Point(1.5, 2.5)]).to_wkt()
['POINT (1.5 2.5)']"#;
}

method_doc! {
    doc_to_wkb;
    body: concat!(r"Serialize to Well-Known Binary.

", crate::writer_ordinate_policy!(), r#"

Parameters
----------
srid : None, 'auto', or int, default None
    Omit the identifier, select the value's explicit EPSG or PostGIS wire-alias
    code, or emit the supplied destination identifier (including zero).

srids : mapping[int, CRS-like], optional
    Validate an emitted nonzero identifier in this destination namespace
    against the geometry CRS. Under ``postgis_geography``, mapping values
    describe catalog CRSs whose effective payload axes are degrees. Supplying
    a mapping does not change coordinates.

convention : {"left", "smaller", "postgis_geography"}, optional
    Encode geographic polygon boundaries under a declared ring convention.
    ``"left"`` preserves the selected region by orienting each boundary;
    ``"smaller"`` rejects regions the reader would not recover; and
    ``"postgis_geography"`` checks PostGIS's source convention and boundary
    roles. Geographic conventions do not reinterpret Planar values.
"#);
    scalar: r"

Returns
-------
bytes
    The WKB payload.

";
    array: r"

Returns
-------
list of bytes
    One WKB payload per row; missing rows yield ``None``.

";
    tail: r#"Notes
-----
The coordinate epoch is not representable in (E)WKB and does not survive a
round-trip; use Arrow interchange when the epoch matters.

Raises
------
GeometryError
    If the selected region cannot be represented by the requested convention,
    a convention is unsupported or conflicts with the selected Space,
    or the string value of ``srid`` is not ``'auto'``.
InvalidGeometryError
    If ``convention="smaller"`` requires scoring an invalid geographic ring.
CRSError
    If ``convention="postgis_geography"`` requires a non-degree or non-geographic
    payload frame; if ``srid='auto'`` has no supported wire SRID; or if ``srids``
    cannot resolve the emitted identifier or verify a CRS-free value.
CRSMismatchError
    If the destination namespace maps the emitted identifier to a different CRS.
TypeError
    If ``srids`` is not a mapping from integer identifiers to CRS values.
OverflowError
    If ``srid`` is outside the unsigned 32-bit range.

See Also
--------
from_wkb : Parse WKB/EWKB back into a geometry.

Examples
--------
>>> import gometry as gm
>>> pt = gm.Point(1, 2)
>>> pt.to_wkt() == gm.from_wkb(pt.to_wkb()).to_wkt()
True"#;
}

method_doc! {
    doc_to_geojson;
    body: concat!(r"Serialize Planar coordinates as `GeoJSON` text. GeoJSON uses OGC:CRS84
longitude/latitude order under RFC 7946 and carries no source CRS label.
CRS-tagged input must use the 2D WGS 84 geographic family
(``EPSG:4326`` or ``OGC:CRS84``) or the 3D longitude/latitude/height family
(``EPSG:4979`` or ``OGC:CRS84h``); reproject other CRS values first. CRS-free
input is explicitly assumed to already be WGS84 longitude/latitude. Coordinates
outside longitude ``[-180, 180]`` or latitude ``[-90, 90]`` are rejected.
Antimeridian-crossing Planar segments retain their stored endpoints; this
writer does not split or densify them. Convert Chart or Spherical values to
Planar Space before export.

", crate::writer_ordinate_policy!(), r"

GeoJSON cannot represent M; drop it with ``with_coordinates(m=None)`` (or ``force_2d()``).

Coordinate epoch is not represented in GeoJSON.");
    scalar: r"

Returns
-------
str
    The `GeoJSON` geometry string.

";
    array: r"

Returns
-------
list of str
    One `GeoJSON` geometry string per row; missing rows yield ``None``.

";
    tail: r#"Raises
------
CRSError
    If the input carries a CRS outside the 2D/3D WGS84 longitude/latitude family.
InvalidGeometryError
    If input carries M ordinates; drop them with ``with_coordinates(m=None)`` (or ``force_2d()``).
GeometryError
    If coordinates cannot be represented in GeoJSON.";

See Also
--------
from_geojson : Parse `GeoJSON` back into a geometry.

Examples
--------
>>> import gometry as gm
>>> gm.Point(1, 2).to_geojson()
'{"type":"Point","coordinates":[1.0,2.0]}'"#;
}

method_doc! {
    doc_validate;
    body: r"Structured validity report in the geometry's coordinate frame.
Geographic validity reads exact quotient topology, so period aliases and seam
cuts do not depend on their stored longitude spelling. An out-of-domain
latitude is reported as ``latitude_out_of_range``; geographic operations that
require coordinate admission still raise.

For quotient-topology issues, the
location is a canonical coordinate of the issue's contact set, chosen
deterministically by minimum latitude then longitude.

Projected and CRS-free geometry uses ordinary
planar OGC validity. A nonempty LineString with fewer than two distinct XY
positions is invalid and reports ``line_collapsed``.";
    scalar: r"

Returns
-------
ValidationReport
    Truthy when valid.

";
    array: r"

Returns
-------
list of ValidationReport
    One report per row; missing rows are ``None``.

";
    tail: r"See Also
--------
is_valid : Boolean-only test.
repair : Fix what the report diagnoses.

Examples
--------
>>> import gometry as gm
>>> bowtie = gm.from_wkt('POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))')
>>> report = bowtie.validate()
>>> (report.is_valid, report.reason)
(False, 'exterior ring has a self-intersection')";
}

method_doc! {
    doc_repair;
    body: r"Repair invalid geometry, returning corrected result(s) (OGC). Already-valid
input is returned unchanged at validation cost. Geographic repair checks exact
quotient validity before rebuilding; when output construction needs seam
vertices it splits the source while preserving traceable Z/M ordinates.
Projected and CRS-free geometry remains planar. A collapsed LineString becomes
a Point at its first coordinate. Collapsed MultiLineString members become a
Point or MultiPoint, combined with surviving linework in a GeometryCollection
when both dimensions remain.

Parameters
----------
method : {'linework', 'structure'}, default linework
    Repair strategy: ``linework`` nodes all boundary linework and selects
    regions from each original ring occurrence's winding modulo two before
    recombining each polygon's shell minus its holes; distinct polygon members
    are unioned. ``structure`` rebuilds each ring's nonzero-winding enclosed
    area and recombines it as shells minus holes.

    At rebuilt vertices, Z is the occurrence-weighted mean of eligible source
    values; M is retained when eligible measures agree. Each axis is resolved
    independently, and an unavailable axis is dropped from the affected result.";
    scalar: r"

Returns
-------
Geometry
    A valid geometry.

";
    array: r"

Returns
-------
GeometryArray
    One valid geometry per row.

";
    tail: r"
Raises
------
InvalidGeometryError
    If the geometry cannot be repaired.

See Also
--------
validate : Structured validity report.
is_valid : Boolean-only test.

Examples
--------
>>> import gometry as gm
>>> bowtie = gm.from_wkt('POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))')
>>> fixed = bowtie.make_valid()
>>> (fixed.is_valid, fixed.geometry_type)
(True, 'MultiPolygon')";
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_to_wkt!(scalar)]
    #[pyo3(signature = (*, srid = None, srids = None, convention = None))]
    pub fn to_wkt(
        &self,
        py: Python<'_>,
        srid: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<String> {
        let convention = parse_wire_convention(convention)?;
        if let Some(convention) = convention {
            validate_wire_convention_space(&self.frame, convention)?;
        }
        let selection = parse_srid_selection(srid)?;
        let namespace = output_namespace(srids, selection, self.crs_str(), true, convention)?;
        self.to_wkt_impl(py, selection, namespace, convention)
    }

    #[doc = doc_to_wkb!(scalar)]
    #[pyo3(signature = (*, srid = None, srids = None, convention = None))]
    pub fn to_wkb<'py>(
        &self,
        py: Python<'py>,
        srid: Option<&Bound<'py, PyAny>>,
        srids: Option<&Bound<'py, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let convention = parse_wire_convention(convention)?;
        if let Some(convention) = convention {
            validate_wire_convention_space(&self.frame, convention)?;
        }
        let selection = parse_srid_selection(srid)?;
        let namespace = output_namespace(srids, selection, self.crs_str(), true, convention)?;
        self.to_wkb_impl(py, selection, namespace, convention)
    }

    #[doc = doc_to_geojson!(scalar)]
    pub fn to_geojson(&self, py: Python<'_>) -> PyResult<String> {
        self.to_geojson_impl(py)
    }

    #[doc = doc_validate!(scalar)]
    pub fn validate(&self, py: Python<'_>) -> PyResult<PyValidationReport> {
        self.reject_curves("validate")?;
        self.validate_impl(py)
    }

    #[doc = doc_repair!(scalar)]
    #[pyo3(
        signature = (*, method = RepairMethod::Linework),
        text_signature = "($self, *, method='linework')"
    )]
    pub fn make_valid(&self, py: Python<'_>, method: RepairMethod) -> PyResult<crate::Typed> {
        self.reject_curves("make_valid")?;
        self.repair_impl(py, method)
    }
}

impl PyGeometryArray {
    /// Admit the convention and the one destination ID before encoding any array rows.
    fn wire_settings(
        &self,
        srid: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<(
        SridSelection,
        Option<crate::io::DestinationCrs>,
        Option<WireConvention>,
    )> {
        let convention = parse_wire_convention(convention)?;
        if let Some(convention) = convention {
            validate_wire_convention_space(&self.frame, convention)?;
        }
        let selection = parse_srid_selection(srid)?;
        let present =
            self.len() != 0 && self.missing().is_none_or(|mask| mask.present_count() != 0);
        // A declared destination is a column-level assertion even if no row emits bytes.
        let check_empty = !present
            && self.crs_str().is_some()
            && matches!(selection, SridSelection::Explicit(_))
            && srids.is_some();
        let namespace = output_namespace(
            srids,
            selection,
            self.crs_str(),
            present || check_empty,
            convention,
        )?;
        if check_empty {
            crate::io::resolve_output_srid(
                self.crs_str(),
                selection,
                namespace.as_ref(),
                "database interchange",
            )?;
        }
        Ok((selection, namespace, convention))
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_to_wkt!(array)]
    #[pyo3(signature = (*, srid = None, srids = None, convention = None))]
    pub fn to_wkt(
        &self,
        py: Python<'_>,
        srid: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let (selection, namespace, convention) = self.wire_settings(srid, srids, convention)?;
        let rows = self.to_wkt_impl(py, selection, namespace, convention)?;
        self.masked_row_list(py, rows)
    }

    #[doc = doc_to_wkb!(array)]
    #[pyo3(signature = (*, srid = None, srids = None, convention = None))]
    pub fn to_wkb(
        &self,
        py: Python<'_>,
        srid: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let (selection, namespace, convention) = self.wire_settings(srid, srids, convention)?;
        let rows = self.to_wkb_impl(py, selection, namespace, convention)?;
        self.masked_row_list(py, rows)
    }

    /// Encode an owning nullable Arrow large-binary column of WKB or EWKB.
    ///
    /// Uses the same SRID and checked boundary convention as `to_wkb`, without
    /// allocating Python bytes per row. Missing rows remain null, not empty geometries.
    ///
    /// Parameters
    /// ----------
    /// srid : int, "auto", or None, optional
    ///     Embed an explicit identifier, select the encodable authority ID, or omit it.
    /// srids : mapping[int, CRS-like], optional
    ///     Check the selected destination identifier against this database namespace.
    ///     No unused entries are resolved and no coordinates are transformed.
    /// convention : {"left", "smaller", "postgis_geography"}, optional
    ///     Encode the selected ring region for the receiving system. Use
    ///     ``postgis_geography`` for a degree-based spherical geography column.
    ///
    /// Returns
    /// -------
    /// object
    ///     An Arrow C array provider owning nullable large-binary WKB values.
    ///     The column has no GeoArrow extension label, Space, or epoch metadata.
    ///
    /// See Also
    /// --------
    /// GeometryArray.to_wkb : Encode the same rows into a Python list.
    #[pyo3(signature = (*, srid=None, srids=None, convention=None))]
    fn to_wkb_column(
        &self,
        py: Python<'_>,
        srid: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        convention: Option<&str>,
    ) -> PyResult<OwnedArrowArray> {
        let (selection, namespace, convention) = self.wire_settings(srid, srids, convention)?;
        self.wkb_column(py, selection, namespace.as_ref(), convention)
    }

    #[doc = doc_to_geojson!(array)]
    pub fn to_geojson(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rows = self.to_geojson_impl(py)?;
        self.masked_row_list(py, rows)
    }

    #[doc = doc_validate!(array)]
    pub fn validate(&self, py: Python<'_>) -> PyResult<Vec<Option<PyValidationReport>>> {
        self.reject_curves("validate")?;
        self.validate_impl(py)
    }

    #[doc = doc_repair!(array)]
    #[pyo3(
        signature = (*, method = RepairMethod::Linework),
        text_signature = "($self, *, method='linework')"
    )]
    pub fn make_valid(&self, py: Python<'_>, method: RepairMethod) -> PyResult<Self> {
        self.reject_curves("make_valid")?;
        self.repair_impl(py, method)
    }
}
