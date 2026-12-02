//! Exact geographic quotient faces, source-owned occupancy and row validity.
//!
//! One admission sweep retains rejected source contacts and polygon-local
//! validity evidence. Raw incidence remains inspectable after rejection;
//! selected-area access requires the admitted support state.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use super::exact::{
    ExactChartPoint, ExactGeographicChartInventory, ExactQuotientKey, ExactSourceRange,
    FallibleAvl, NodedExactChart, QuotientNodeId, SourceEdgeId, SourceEdgeKind, SourcePolygonId,
    SourceRingId, SourceRowId, point_on_exact_segment,
};
use crate::error::{ResourceError, Result};
use crate::geographic::{ChartPole, GeographicFrame};
use crate::geometry::graph::{FaceArc, FaceWalkStep, GlobalFaceWalk};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{RootCatalog, RootId};
use crate::geometry::segments::ordering::{try_sort_by, try_sort_by_with_work};
use crate::geometry::source_support::RingKind;
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::{
    Bounds, De9im, Dimension, ExpansionBudget, GeometryErrorKind, Loc, Point, Segment,
    SegmentIndex, Shape, ValidationIssue,
};
use crate::heap_size::HeapSize;

mod admission;
mod area_validity;
mod build;
pub(in crate::geometry) use build::ChartGridSelection;
mod collapsed_support;
mod coverage_diagnostics;
mod cut_chart;
mod cut_index;
mod cut_selection;
mod derived;
pub(in crate::geometry) use derived::DerivedChartTopology;
mod exact_cells;
mod face_validity;
mod global_faces;
mod host_sweep;
mod location;
mod mapped;
mod model;
mod native_region;
pub(crate) use native_region::{NativeChartCurve, NativeChartQuery, NativeChartSource};
mod occupancy;
mod periodic_embedding;
mod rectangle;
mod retained;
pub(in crate::geometry::topology) use retained::{QRecipient, RetainedQDrawing};
pub(crate) use retained::{SelectedChartComplex, SelectedChartCut};
pub(in crate::geometry::topology) mod ring_roles;
mod rotation;
mod row_support;
mod selection;
mod spatial_index;
pub(in crate::geometry::topology) use selection::OriginalChartSelection;
mod validity;

use self::admission::{
    RingFaceRule, RingSourceDomain, SourceRegionIssue, TraceContact, ring_face_rules,
    source_ring_domains,
};
use self::area_validity::{AreaState, AreaValidity, RegionRules, ValiditySweep};
use self::collapsed_support::{
    append_explicit_node_point_support, collapsed_point_candidates,
    collect_collapsed_shell_candidates, span_has_collapsed_shell, trim_collapsed_points_on_face,
};
use self::cut_chart::{make_cut_chart, q_port_node};
pub(super) use self::cut_index::QCutIndex;
use self::cut_index::{
    apply_cut_event_winding, apply_ring_transition, for_each_span_ring_transition,
    source_ring_transition, span_has_ring_transition,
};
use self::cut_selection::select_cut;
#[cfg(test)]
use self::cut_selection::{
    chart_edge_longitude_intervals, chart_has_cut_port, select_edge_free_cut,
};
use self::face_validity::FaceOccupancyState;
pub(super) use self::global_faces::global_face_structure;
#[cfg(test)]
use self::global_faces::north_pole_ring_windings;
use self::global_faces::{SeedFaceGerm, build_global_face_topology};
use self::host_sweep::resolve_host_queries;
use self::location::{
    lift_query_point, locate_q_node, locate_q_span, location_in_area_face, location_in_global_face,
    q_face_has_row, span_crosses_north_ray,
};
pub(in crate::geometry) use self::mapped::{
    MappedAttempt, MappedEdge, MappedPort, MappedQCandidate, MappedSampleRequest,
};
pub(super) use self::model::{
    ChartSpan, ChartSpanId, CutChart, CutIntervalId, ExactGeographicQ, GlobalFaceId,
    GlobalFaceStructure, QComponentId, QDart, QDartId, QFaceChart, QLocalFace, QLocalFaceId, QNode,
    QNodeId, QNodeKey, QPort, QPortId, QRowLocations, QSpanOwner, QuotientFaces,
};
pub(crate) use self::model::{ExactGeographicPointLocation, ExactGeographicTopology};
use self::model::{
    GlobalFaceTopology, HostGerm, HostQuery, HostQueryTarget, HostRoot, PortCandidate, QCutEvent,
    QCutInterval, ROOT_CUT_FACE_SIDE, RingTransition, SeamBoundaryOwner, SeamOwnerSide,
    SeedRaySpan, SpanOccurrence, point_heap_bytes, rational_heap_bytes, source_range_heap_bytes,
};
pub(super) use self::occupancy::GlobalFaceRowOccupancy;
use self::occupancy::{GlobalFaceRowLocations, GlobalFaceRowProducts};
pub(crate) use self::rectangle::ExactGeographicRectangleLocation;
use self::rectangle::ExactQRectangleWindows;
#[cfg(test)]
use self::rotation::compare_q_darts;
use self::rotation::{
    UnionFind, face_in_direction, face_west_of_cut_at_pole, face_west_of_cut_with_work,
};
use self::row_support::{
    CollapsedPointFaces, GlobalNodeRowSupport, GlobalSpanRowSupport, build_node_line_boundary_rows,
    build_span_line_rows,
};
pub(super) use self::spatial_index::QSpatialItem;
use self::spatial_index::{QSpatialIndex, outward_segment_proxy};
pub(in crate::geometry) use crate::geometry::exact_point::{
    exact_segments_intersect, exact_segments_intersect_with_work,
};

#[cfg(test)]
mod tests;
