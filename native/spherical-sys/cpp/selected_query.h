// Read-only predicates over Rust-selected canonical spherical cells.
#pragma once

#include "bridge.h"

struct GometrySphericalSelectedQuery;

enum class GometrySphericalSelectedFeatureKind : std::uint8_t {
  Interior = 0,
  Node = 1,
  Edge = 2,
};

struct GometrySphericalSelectedFeature {
  GometrySphericalSelectedFeatureKind kind;
  std::uint32_t nodes[2];
};

// A numerical contact direction and provenance in both selected supports.
struct GometrySphericalSelectedContact {
  GometrySphericalRay point;
  GometrySphericalSelectedFeature left;
  GometrySphericalSelectedFeature right;
};

// Side bits are west/south/east/north (1/2/4/8). Endpoint identity is explicit:
// 0 constructed, 1 original start, 2 original end. The two numerical
// barycentric weights retain both endpoint distances; neither weight
// establishes identity.
struct GometrySphericalWindowContact {
  GometrySphericalEdge edge;
  double weights[2];
  double coordinates[2];
  std::uint8_t sides;
  std::uint8_t endpoint;
  std::uint8_t coincident_sides;
};

extern "C" {
GometrySphericalSelectedQuery *
gometry_spherical_selected_query(const GometrySphericalRay *,
                                 const GometrySphericalEdge *, std::size_t,
                                 const std::size_t *, std::size_t, std::uint8_t,
                                 const GometrySphericalEdge *, std::size_t,
                                 const std::uint32_t *, std::size_t) noexcept;
void gometry_spherical_selected_query_drop(
    GometrySphericalSelectedQuery *) noexcept;
const char *
gometry_spherical_selected_query_error(const GometrySphericalSelectedQuery *,
                                       std::size_t *) noexcept;
// Copy cached west/south/east/north radians. Zero means Empty; one writes all
// bounds. West > east denotes a longitude interval crossing the antimeridian.
int gometry_spherical_selected_query_bounds_radians(
    const GometrySphericalSelectedQuery *, double *) noexcept;
// -1 is an error; otherwise zero/one are closed-support point membership.
int gometry_spherical_selected_query_point(
    GometrySphericalSelectedQuery *, const GometrySphericalRay *) noexcept;
// -1 is an error; zero means absent; one writes the occupied source feature.
int gometry_spherical_selected_query_locate_point(
    GometrySphericalSelectedQuery *, const GometrySphericalRay *,
    GometrySphericalSelectedFeature *) noexcept;
// -1 is an error; otherwise zero/one are closed-support intersection.
int gometry_spherical_selected_query_intersects(
    GometrySphericalSelectedQuery *, GometrySphericalSelectedQuery *) noexcept;
// -1 is an error; zero means disjoint; one writes an attained contact.
int gometry_spherical_selected_query_contact(
    GometrySphericalSelectedQuery *, GometrySphericalSelectedQuery *,
    GometrySphericalSelectedContact *) noexcept;
// -1 is an error; zero/one/two mean Outside/Boundary/Interior.
int gometry_spherical_selected_query_polygon(GometrySphericalSelectedQuery *,
                                             const GometrySphericalRay *,
                                             std::size_t) noexcept;
// Conservative candidate only: longitude/latitude degree bounds, west/south/
// east/north. Boundary means unresolved, not a proved intersection.
int gometry_spherical_selected_query_rectangle_candidate(
    GometrySphericalSelectedQuery *, const double *) noexcept;
// Outer-cell proof for a closed canonical degree rectangle, west/south/east/
// north. Reads four doubles synchronously; retains no target storage. -1 is a
// native error; 0/2 prove Outside/Interior; 1 is unresolved, including invalid
// bounds. Degree conversion and physical seam/pole closure are outward.
int gometry_spherical_selected_query_rectangle_enclosure(
    GometrySphericalSelectedQuery *, const double *) noexcept;
// Closed overlap with the actual latitude parallels and meridians. Physical
// pole closure does not widen the rectangle's other latitude slices.
int gometry_spherical_selected_query_rectangle_intersects(
    GometrySphericalSelectedQuery *, const double *) noexcept;
// Complete closed coverage of a positive-area canonical degree rectangle.
int gometry_spherical_selected_query_rectangle_covers(
    GometrySphericalSelectedQuery *, const double *) noexcept;
// Contacts with true parallels/meridians in query-owned scratch, borrowed until
// the next mutable query call. No source construction or encoding is performed.
int gometry_spherical_selected_query_window_contacts(
    GometrySphericalSelectedQuery *, const double *,
    const GometrySphericalWindowContact **, std::size_t *) noexcept;
// Conservative edge nominations enclosing both the degree rectangle and four
// borrowed represented west/south/east/north side directions. No contact or
// endpoint classification. Query-owned scratch lives until the next mutable
// query call; invalid bounds/directions leave the output pointer/count null/zero.
int gometry_spherical_selected_query_window_candidate_edges(
    GometrySphericalSelectedQuery *, const double *,
    const GometrySphericalRay *,
    const GometrySphericalEdge **, std::size_t *) noexcept;
}
