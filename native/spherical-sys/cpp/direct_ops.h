// Direct S2 spherical point-in-region index and Boolean overlay operations.
#pragma once

#include "bridge.h"

struct GometrySphericalPointIndex;
struct GometrySphericalBooleanResult;

// Flat description of one operand's admitted spherical geometry.
struct GometrySphericalDirectInput {
  const GometrySphericalSite *loop_sites;
  std::size_t loop_site_count;
  const std::size_t *loop_offsets;
  std::size_t loop_offset_count;
  // CSR offsets into loops (length = polygon_count + 1); empty if no polygons.
  const std::size_t *polygon_offsets;
  std::size_t polygon_offset_count;
  std::uint8_t is_full;

  const GometrySphericalSite *line_sites;
  std::size_t line_site_count;
  const std::size_t *line_offsets;
  std::size_t line_offset_count;

  const GometrySphericalRay *line_boundaries;
  std::size_t line_boundary_count;

  const GometrySphericalSite *points;
  std::size_t point_count;
};

// Emitted vertex from a direct S2 Boolean operation.
// When has_coordinates is nonzero, coordinates holds the exact original
// authored [lon, lat]; otherwise ray holds the constructed unit direction.
struct GometrySphericalDirectVertex {
  double coordinates[2];
  double ray[3];
  std::uint8_t has_coordinates;
};

// Status codes returned by direct S2 builders.
// 0 = Ok, 1 = FallbackRequired (self-intersection/degeneracy/unhandled), 2 = Error.
extern "C" {
GometrySphericalPointIndex *gometry_spherical_point_index_build(
    const GometrySphericalDirectInput *input, int *status) noexcept;
void gometry_spherical_point_index_drop(
    GometrySphericalPointIndex *index) noexcept;
std::size_t gometry_spherical_point_index_heap_bytes(
    const GometrySphericalPointIndex *index) noexcept;
// Locate a batch of unit rays. Output bytes: 0 = Exterior, 1 = Boundary, 2 = Interior.
// Completely read-only and thread-safe across concurrent callers.
void gometry_spherical_point_index_locate_batch(
    const GometrySphericalPointIndex *index, const GometrySphericalRay *rays,
    std::size_t count, std::uint8_t *out_locations) noexcept;

// op: 0 = Intersection, 1 = Union, 2 = Difference, 3 = SymmetricDifference.
GometrySphericalBooleanResult *gometry_spherical_boolean_op(
    std::uint8_t op, const GometrySphericalDirectInput *left,
    const GometrySphericalDirectInput *right, int *status) noexcept;
void gometry_spherical_boolean_result_drop(
    GometrySphericalBooleanResult *result) noexcept;
std::uint8_t gometry_spherical_boolean_result_is_full(
    const GometrySphericalBooleanResult *result) noexcept;
const GometrySphericalDirectVertex *gometry_spherical_boolean_result_vertices(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept;
// Ring CSR offsets into vertices (length = ring_count + 1).
const std::size_t *gometry_spherical_boolean_result_ring_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept;
// Polygon CSR offsets into rings (length = polygon_count + 1).
// Each polygon's first ring is its shell; subsequent rings are its holes.
const std::size_t *gometry_spherical_boolean_result_polygon_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept;
// Polyline vertex CSR offsets into vertices (length = polyline_count + 1).
const std::size_t *gometry_spherical_boolean_result_line_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept;
// Range of residual points at the tail of vertices: [start, vertices_count).
std::size_t gometry_spherical_boolean_result_points_start(
    const GometrySphericalBooleanResult *result) noexcept;
}
