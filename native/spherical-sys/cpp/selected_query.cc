// Prepared queries borrow canonical rays. Rust supplies selected boundaries,
// residual curves and points; the index never constructs or republishes sites.
#include "selected_query.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "s2/mutable_s2shape_index.h"
#include "s2/s1angle.h"
#include "s2/s1chord_angle.h"
#include "s2/s2boolean_operation.h"
#include "s2/s2cell.h"
#include "s2/s2closest_edge_query.h"
#include "s2/s2contains_point_query.h"
#include "s2/s2edge_crossings.h"
#include "s2/s2latlng.h"
#include "s2/s2latlng_rect.h"
#include "s2/s2latlng_rect_bounder.h"
#include "s2/s2lax_polygon_shape.h"
#include "s2/s2predicates.h"
#include "s2/s2shape.h"
#include "s2/s2shape_index_region.h"
#include "s2/s2shapeutil_get_reference_point.h"
#include "s2/s2shapeutil_visit_crossing_edge_pairs.h"

static_assert(sizeof(GometrySphericalWindowContact) == 48);
static_assert(offsetof(GometrySphericalWindowContact, weights) == 8);
static_assert(offsetof(GometrySphericalWindowContact, coordinates) == 24);
static_assert(offsetof(GometrySphericalWindowContact, sides) == 40);
static_assert(offsetof(GometrySphericalWindowContact, endpoint) == 41);
static_assert(offsetof(GometrySphericalWindowContact, coincident_sides) == 42);

namespace {
S2Point point(const GometrySphericalRay &ray) {
  return S2Point(ray.coordinates[0], ray.coordinates[1], ray.coordinates[2]);
}

template <class T> std::vector<T> copy(const T *data, std::size_t count) {
  return count == 0 ? std::vector<T>() : std::vector<T>(data, data + count);
}

// The source coordinates stay in the immutable construction. Only selected
// endpoint identities and polygon chain offsets are retained by this index.
class CanonicalShape final : public S2Shape {
public:
  CanonicalShape(int dimension, const GometrySphericalRay *rays,
                 const std::vector<GometrySphericalEdge> &edges,
                 const std::vector<std::size_t> &starts)
      : dimension_(dimension), rays_(rays), edges_(edges), starts_(starts) {}

  int num_edges() const override { return static_cast<int>(edges_.size()); }
  Edge edge(int id) const override {
    const auto &ends = edges_[id].endpoints;
    return Edge(point(rays_[ends[0]]), point(rays_[ends[1]]));
  }
  GometrySphericalEdge edge_nodes(int id) const { return edges_[id]; }
  int dimension() const override { return dimension_; }
  ReferencePoint GetReferencePoint() const override {
    return dimension_ == 2 ? s2shapeutil::GetReferencePoint(*this)
                           : ReferencePoint::Contained(false);
  }
  int num_chains() const override {
    return dimension_ == 2 ? static_cast<int>(starts_.size() - 1) : num_edges();
  }
  Chain chain(int id) const override {
    return dimension_ == 2
               ? Chain(static_cast<int>(starts_[id]),
                       static_cast<int>(starts_[id + 1] - starts_[id]))
               : Chain(id, 1);
  }
  Edge chain_edge(int id, int offset) const override {
    return edge(chain(id).start + offset);
  }
  ChainPosition chain_position(int id) const override {
    if (dimension_ != 2) {
      return ChainPosition(id, 0);
    }
    const auto after = std::upper_bound(starts_.begin(), starts_.end(),
                                        static_cast<std::size_t>(id));
    const int chain_id = static_cast<int>(after - starts_.begin()) - 1;
    return ChainPosition(chain_id, id - static_cast<int>(starts_[chain_id]));
  }

private:
  int dimension_;
  const GometrySphericalRay *rays_;
  const std::vector<GometrySphericalEdge> &edges_;
  const std::vector<std::size_t> &starts_;
};

S2BooleanOperation::Options closed_options() {
  S2BooleanOperation::Options options;
  options.set_polygon_model(S2BooleanOperation::PolygonModel::CLOSED);
  options.set_polyline_model(S2BooleanOperation::PolylineModel::CLOSED);
  return options;
}
} // namespace

struct GometrySphericalSelectedQuery {
  // Indexes must be destroyed before the selected-identity buffers they borrow.
  std::vector<GometrySphericalEdge> area;
  std::vector<std::size_t> starts;
  std::vector<GometrySphericalEdge> lines;
  std::vector<GometrySphericalEdge> points;
  std::vector<GometrySphericalWindowContact> window_contacts;
  std::vector<GometrySphericalEdge> window_candidate_edges;
  std::string error;
  S2LatLngRect bounds = S2LatLngRect::Empty();
  MutableS2ShapeIndex index;
  // Lazy zero-distance candidate scratch borrows this same address-stable
  // index and is destroyed before it.
  std::unique_ptr<S2ClosestEdgeQuery> zero_edges;

  bool full() const { return area.empty() && starts.size() == 2; }
  bool empty() const { return index.num_shape_ids() == 0; }
};

namespace {
// Enclose exact degree * pi / 180, rounding each arithmetic operation outward.
// These adjacent binary64 values straddle mathematical pi; S1Angle::Degrees
// alone multiplies by a rounded conversion factor and is not an outer bound.
double degree_endpoint(double degrees, bool upper) {
  constexpr double pi_lo = 0x1.921fb54442d18p+1;
  constexpr double pi_hi = 0x1.921fb54442d19p+1;
  // Multiplication by a negative endpoint reverses the pi-bound choice.
  const double pi = upper == (degrees >= 0) ? pi_hi : pi_lo;
  const double direction = upper ? std::numeric_limits<double>::infinity()
                                 : -std::numeric_limits<double>::infinity();
  const double product = std::nextafter(degrees * pi, direction);
  return std::nextafter(product / 180.0, direction);
}

// Admission precedes Full/Empty shortcuts: invalid windows cannot certify
// either result. Clamping uses S2's canonical seam/pole coordinates, not a
// longitude remainder (which could turn an expanded interval into its
// complement). S1Interval preserves the -pi/+pi alias and the full interval.
bool rectangle_enclosure(const double *bounds, S2LatLngRect &rectangle) {
  for (int i = 0; i != 4; ++i) {
    if (!std::isfinite(bounds[i]))
      return false;
  }
  if (bounds[0] < -180 || bounds[0] > bounds[2] || bounds[2] > 180 ||
      bounds[1] < -90 || bounds[1] > bounds[3] || bounds[3] > 90)
    return false;
  rectangle =
      S2LatLngRect(
          R1Interval(std::max(-M_PI_2, degree_endpoint(bounds[1], false)),
                     std::min(M_PI_2, degree_endpoint(bounds[3], true))),
          S1Interval(std::max(-M_PI, degree_endpoint(bounds[0], false)),
                     std::min(M_PI, degree_endpoint(bounds[2], true))))
          .PolarClosure();
  return true;
}

// Enclose the side equations actually used by Rust, rather than assuming its
// rounded sine/cosine ratio is the exact-real degree angle. S2LatLng conversion
// errs by at most 0.955 * epsilon in latitude and epsilon in longitude;
// 2 * epsilon covers conversion of both the side and a contained candidate.
// See the pinned S2LatLngRectBounder::GetBound conversion-error analysis.
// This is broadphase padding only: represented predicates decide incidence.
S2LatLngRect
represented_rectangle_enclosure(const double *bounds,
                                const GometrySphericalRay *directions) {
  S2LatLngRect degree_bound;
  if (!rectangle_enclosure(bounds, degree_bound))
    throw std::invalid_argument("invalid spherical candidate rectangle");
  std::array<S2LatLng, 4> angles;
  for (int side = 0; side != 4; ++side) {
    const S2Point direction = point(directions[side]);
    for (int axis = 0; axis != 3; ++axis) {
      if (!std::isfinite(direction[axis]))
        throw std::invalid_argument("nonfinite spherical candidate side");
    }
    const double squared = direction.Norm2();
    if (std::fabs(squared - 1) > 4 * std::numeric_limits<double>::epsilon() ||
        (side % 2 == 0 ? direction.z() != 0
                       : direction.y() != 0 || direction.x() < 0))
      throw std::invalid_argument(
          "invalid represented spherical candidate side");
    angles[side] = S2LatLng(direction);
  }
  constexpr double error = 2 * std::numeric_limits<double>::epsilon();
  const auto west =
      S1Interval::FromPoint(angles[0].lng().radians()).Expanded(error);
  const auto east =
      S1Interval::FromPoint(angles[2].lng().radians()).Expanded(error);
  // An unresolved/collapsed longitude ordering can admit the opposite branch
  // of the two half-planes. Keep all longitudes in this bounded slow path.
  const auto longitude =
      west.Intersects(east)
          ? S1Interval::Full()
          : S1Interval(angles[0].lng().radians(), angles[2].lng().radians())
                .Expanded(error);
  const auto latitude = R1Interval::FromPointPair(angles[1].lat().radians(),
                                                  angles[3].lat().radians())
                            .Expanded(error);
  const R1Interval clamped_latitude(std::max(-M_PI_2, latitude.lo()),
                                    std::min(M_PI_2, latitude.hi()));
  return degree_bound.Union(S2LatLngRect(clamped_latitude, longitude))
      .PolarClosure();
}

S2ClosestEdgeQuery &zero_edges(GometrySphericalSelectedQuery &selected) {
  if (!selected.zero_edges) {
    S2ClosestEdgeQuery::Options options;
    options.set_include_interiors(false);
    // Conservative admission only; exact predicates refine every candidate.
    options.set_conservative_max_distance(S1ChordAngle::Zero());
    selected.zero_edges =
        std::make_unique<S2ClosestEdgeQuery>(&selected.index, options);
  }
  return *selected.zero_edges;
}

GometrySphericalSelectedFeature node_feature(std::uint32_t node) {
  return {GometrySphericalSelectedFeatureKind::Node, {node, node}};
}

GometrySphericalSelectedFeature edge_feature(GometrySphericalEdge edge) {
  return {GometrySphericalSelectedFeatureKind::Edge,
          {edge.endpoints[0], edge.endpoints[1]}};
}

// Closed membership and source-feature lookup share the same indexed
// candidates. Exact predicates, rather than a closest-point estimate, establish
// each hit.
bool locate_point(GometrySphericalSelectedQuery &selected, const S2Point &probe,
                  GometrySphericalSelectedFeature &feature) {
  if (selected.full()) {
    feature = {GometrySphericalSelectedFeatureKind::Interior, {0, 0}};
    return true;
  }
  if (selected.empty())
    return false;
  auto &edges = zero_edges(selected);
  S2ClosestEdgeQuery::PointTarget point_target(probe);
  bool found = false;
  edges.VisitClosestEdges(
      &point_target, edges.options(),
      [&](const S2ClosestEdgeQuery::Result &result) {
        const auto edge = edges.GetEdge(result);
        const auto *shape = static_cast<const CanonicalShape *>(
            selected.index.shape(result.shape_id()));
        const auto nodes = shape->edge_nodes(result.edge_id());
        if (s2pred::CompareDistance(probe, edge.v0, S1ChordAngle::Zero()) ==
            0) {
          feature = node_feature(nodes.endpoints[0]);
        } else if (s2pred::CompareDistance(probe, edge.v1,
                                           S1ChordAngle::Zero()) == 0) {
          feature = node_feature(nodes.endpoints[1]);
        } else if (s2pred::CompareEdgeDistance(probe, edge.v0, edge.v1,
                                               S1ChordAngle::Zero()) == 0) {
          feature = edge_feature(nodes);
        } else {
          return true;
        }
        found = true;
        return false;
      });
  if (found)
    return true;
  // Area, when present, is the first indexed shape. Closed edge and point
  // support was checked above, so only an occupied open face remains.
  if (selected.index.shape(0)->dimension() == 2) {
    S2ContainsPointQuery area(&selected.index, S2VertexModel::CLOSED);
    if (area.ShapeContains(0, probe)) {
      feature = {GometrySphericalSelectedFeatureKind::Interior, {0, 0}};
      return true;
    }
  }
  return false;
}

bool covers_point(GometrySphericalSelectedQuery &selected,
                  const S2Point &probe) {
  GometrySphericalSelectedFeature feature;
  return locate_point(selected, probe, feature);
}

// Refine conservative index candidates using exact physical zero distance.
bool edge_meets_support(GometrySphericalSelectedQuery &selected,
                        const S2Shape::Edge &probe) {
  auto &edges = zero_edges(selected);
  S2ClosestEdgeQuery::EdgeTarget target(probe.v0, probe.v1);
  bool found = false;
  edges.VisitClosestEdges(
      &target, edges.options(), [&](const S2ClosestEdgeQuery::Result &result) {
        const auto edge = edges.GetEdge(result);
        found =
            s2pred::CompareEdgePairDistance(probe.v0, probe.v1, edge.v0,
                                            edge.v1, S1ChordAngle::Zero()) == 0;
        return !found;
      });
  return found;
}

bool edge_supports_intersect(GometrySphericalSelectedQuery &left,
                             GometrySphericalSelectedQuery &right) {
  auto &left_edges = zero_edges(left);
  S2ClosestEdgeQuery::ShapeIndexTarget target(&right.index);
  target.set_include_interiors(false);
  bool found = false;
  left_edges.VisitClosestEdges(
      &target, left_edges.options(),
      [&](const S2ClosestEdgeQuery::Result &left_result) {
        found = edge_meets_support(right, left_edges.GetEdge(left_result));
        return !found;
      });
  return found;
}

// S2LatLngRect's boundary helper tests proper longitude crossings and excludes
// latitude tangencies. Closed support also includes a tangent and an equatorial
// span coincident with a requested parallel.
template <class Visit>
bool visit_latitude_contacts(const S2Shape::Edge &edge, double latitude,
                             const S1Interval &longitude, Visit visit) {
  S2Point normal = S2::RobustCrossProd(edge.v0, edge.v1).Normalize();
  if (normal.z() < 0)
    normal = -normal;
  const S2Point along =
      S2::RobustCrossProd(normal, S2Point(0, 0, 1)).Normalize();
  const S2Point high = along.CrossProd(normal);
  const double height = std::sin(latitude);
  // Use the same angular latitude owner as endpoint incidence. Independent
  // normalization and sine rounding need not give height/high.z() exactly one
  // at a declared extremum; solving that quotient can invent two nearby cuts.
  const bool tangent = std::fabs(latitude) == S2LatLng(high).lat().radians();
  if (!tangent && std::fabs(height) > high.z())
    return false;
  if (high.z() == 0) {
    if (height != 0)
      return false;
    return longitude.Intersects(S1Interval::FromPointPair(
        S2LatLng(edge.v0).lng().radians(), S2LatLng(edge.v1).lng().radians()));
  }
  const double cosine =
      tangent ? std::copysign(1.0, latitude) : height / high.z();
  const double sine = std::sqrt((1 - cosine) * (1 + cosine));
  const double angle = std::atan2(sine, cosine);
  // Literal endpoint incidence comes from the source angular owner, before
  // evaluating a numerical interior inverse. Re-solving that same parallel can
  // move its root a few ulps beyond an endpoint or invent a second near-end
  // cut.
  const bool endpoint_latitudes[2] = {
      S2LatLng(edge.v0).lat().radians() == latitude,
      S2LatLng(edge.v1).lat().radians() == latitude};
  const double endpoint_branches[2] = {edge.v0.DotProd(along),
                                       edge.v1.DotProd(along)};
  for (int endpoint = 0; endpoint < 2; ++endpoint) {
    const S2Point &point = endpoint == 0 ? edge.v0 : edge.v1;
    if (endpoint_latitudes[endpoint] &&
        longitude.Contains(S2LatLng(point).lng().radians()) &&
        visit(point, std::uint8_t(endpoint + 1)))
      return true;
  }
  const auto source = S1Interval::FromPointPair(
      std::atan2(edge.v0.DotProd(along), edge.v0.DotProd(high)),
      std::atan2(edge.v1.DotProd(along), edge.v1.DotProd(high)));
  for (const double direction : {1.0, -1.0}) {
    if (sine == 0 && direction < 0)
      continue; // The two algebraic roots are one declared tangent contact.
    bool retained_endpoint = false;
    for (int endpoint = 0; endpoint < 2; ++endpoint) {
      if (endpoint_latitudes[endpoint] &&
          (sine == 0 || (direction > 0 ? endpoint_branches[endpoint] >= 0
                                       : endpoint_branches[endpoint] <= 0)))
        retained_endpoint = true;
    }
    if (retained_endpoint)
      continue;
    if (!source.Contains(direction * angle))
      continue;
    const S2Point crossing = cosine * high + (direction * sine) * along;
    if (longitude.Contains(std::atan2(crossing.y(), crossing.x())) &&
        visit(crossing, std::uint8_t(0)))
      return true;
  }
  return false;
}

bool closed_latitude_contact(const S2Shape::Edge &edge, double latitude,
                             const S1Interval &longitude) {
  return visit_latitude_contacts(
      edge, latitude, longitude,
      [](const S2Point &, std::uint8_t) { return true; });
}

// Keep source-codec coordinate-axis identities instead of evaluating sin(pi).
S2Point meridian_direction(double degrees) {
  if (degrees == 0)
    return S2Point(1, 0, 0);
  if (degrees == 90)
    return S2Point(0, 1, 0);
  if (degrees == -90)
    return S2Point(0, -1, 0);
  if (std::fabs(degrees) == 180)
    return S2Point(-1, 0, 0);
  const double radians = S1Angle::Degrees(degrees).radians();
  return S2Point(std::cos(radians), std::sin(radians), 0);
}

void append_window_contacts(std::vector<GometrySphericalWindowContact> &output,
                            GometrySphericalEdge nodes,
                            const S2Shape::Edge &edge,
                            const S2LatLngRect &rectangle,
                            const double *bounds) {
  if (edge.v0 == edge.v1)
    return;
  const S2Point normal = S2::RobustCrossProd(edge.v0, edge.v1).Normalize();
  const S2Point tangent = normal.CrossProd(edge.v0);
  const double length =
      std::atan2(edge.v1.DotProd(tangent), edge.v1.DotProd(edge.v0));
  const auto endpoint_sides = [&](const S2Point &point) {
    const S2LatLng angular(point);
    const bool pole = point.x() == 0 && point.y() == 0;
    std::uint8_t sides = 0;
    if (!rectangle.lat().Contains(angular.lat().radians()) ||
        (!pole && !rectangle.lng().Contains(angular.lng().radians())))
      return sides;
    if (!rectangle.lng().is_full()) {
      if (pole) {
        // Longitude is undefined at the physical pole: it belongs to both
        // meridian sides of every non-full longitude wedge.
        sides |= std::uint8_t((1 << 0) | (1 << 2));
      } else {
        for (const int side : {0, 2}) {
          if (S1Interval::FromPoint(angular.lng().radians())
                  .Contains(S1Angle::Degrees(bounds[side]).radians()))
            sides |= std::uint8_t(1 << side);
        }
      }
    }
    for (const int side : {1, 3}) {
      if (angular.lat().radians() == S1Angle::Degrees(bounds[side]).radians())
        sides |= std::uint8_t(1 << side);
    }
    return sides;
  };
  const std::uint8_t endpoint_masks[2] = {endpoint_sides(edge.v0),
                                          endpoint_sides(edge.v1)};
  std::uint8_t coincident_sides = 0;
  if (edge.v0.z() == 0 && edge.v1.z() == 0) {
    for (const int side : {1, 3}) {
      if (S1Angle::Degrees(bounds[side]).radians() == 0)
        coincident_sides |= std::uint8_t(1 << side);
    }
  }
  for (const int side : {0, 2}) {
    if (rectangle.lng().is_full())
      continue;
    const auto on_meridian = [&](const S2Point &point) {
      // At a pole the incident nonpolar endpoint supplies longitude. Else use
      // this same native angular identity as endpoint_sides and rectangle
      // queries.
      return (point.x() == 0 && point.y() == 0) ||
             S1Interval::FromPoint(S2LatLng(point).lng().radians())
                 .Contains(S1Angle::Degrees(bounds[side]).radians());
    };
    if (on_meridian(edge.v0) && on_meridian(edge.v1))
      coincident_sides |= std::uint8_t(1 << side);
  }
  const auto append = [&](const S2Point &point, std::uint8_t sides,
                          std::uint8_t endpoint) {
    sides |= coincident_sides;
    if (point.x() == 0 && point.y() == 0) {
      // Every physical pole contact is also on its closed polar parallel,
      // whether the source incidence is an endpoint or an interior edge root.
      if (point.z() < 0 && bounds[1] == -90)
        sides |= std::uint8_t(1 << 1);
      if (point.z() > 0 && bounds[3] == 90)
        sides |= std::uint8_t(1 << 3);
    }
    // Exact coordinate-axis coincidences remain source incidence, including
    // the corner where a second rectangle side cuts the same native carrier.
    if (edge.v0.z() == 0 && edge.v1.z() == 0) {
      for (const int side : {1, 3}) {
        if (S1Angle::Degrees(bounds[side]).radians() == 0)
          sides |= std::uint8_t(1 << side);
      }
    }
    for (const int side : {0, 2}) {
      if (rectangle.lng().is_full())
        continue;
      if (bounds[side] != 0 && std::fabs(bounds[side]) != 90 &&
          std::fabs(bounds[side]) != 180)
        continue;
      const S2Point direction = meridian_direction(bounds[side]);
      const S2Point plane(-direction.y(), direction.x(), 0);
      if (plane.DotProd(point) == 0 && direction.DotProd(point) >= 0)
        sides |= std::uint8_t(1 << side);
    }
    const S2LatLng angular(point);
    double weights[2] = {endpoint == 1 ? 1.0 : 0.0, endpoint == 1 ? 0.0 : 1.0};
    if (endpoint == 0) {
      const S2Point from = point.CrossProd(edge.v0);
      const S2Point to = point.CrossProd(edge.v1);
      int axis = 0;
      for (int candidate = 1; candidate < 3; ++candidate) {
        if (std::fabs(from[candidate]) + std::fabs(to[candidate]) >
            std::fabs(from[axis]) + std::fabs(to[axis]))
          axis = candidate;
      }
      const double denominator = from[axis] - to[axis];
      if (denominator == 0)
        throw std::runtime_error(
            "source-window contact has no representable native weights");
      weights[0] = std::clamp(-to[axis] / denominator, 0.0, 1.0);
      weights[1] = std::clamp(from[axis] / denominator, 0.0, 1.0);
      if (!std::isfinite(weights[0]) || !std::isfinite(weights[1]) ||
          (weights[0] == 0 && weights[1] == 0))
        throw std::runtime_error(
            "source-window contact weights are not finite");
    }
    double longitude = angular.lng().degrees();
    double latitude = angular.lat().degrees();
    if ((sides & 1) != 0)
      longitude = bounds[0];
    else if ((sides & 4) != 0)
      longitude = bounds[2];
    if ((sides & 2) != 0)
      latitude = bounds[1];
    else if ((sides & 8) != 0)
      latitude = bounds[3];
    output.push_back({nodes,
                      {weights[0], weights[1]},
                      {longitude, latitude},
                      sides,
                      endpoint,
                      coincident_sides});
  };
  for (int endpoint = 0; endpoint < 2; ++endpoint) {
    if (endpoint_masks[endpoint] != 0)
      append(endpoint == 0 ? edge.v0 : edge.v1, endpoint_masks[endpoint],
             std::uint8_t(endpoint + 1));
  }
  const auto constructed = [&](const S2Point &point, std::uint8_t sides) {
    const double angle =
        std::atan2(point.DotProd(tangent), point.DotProd(edge.v0));
    if (angle == 0 && (endpoint_masks[0] & sides) != 0)
      return;
    if (angle == length && (endpoint_masks[1] & sides) != 0)
      return;
    if (!(angle > 0 && angle < length))
      throw std::runtime_error(
          "source-window root has no ordered interior representation");
    append(point, sides, 0);
  };
  if (!rectangle.lng().is_full()) {
    for (const int side : {0, 2}) {
      if ((coincident_sides & (1 << side)) != 0)
        continue;
      if (((endpoint_masks[0] | endpoint_masks[1]) & (1 << side)) != 0)
        continue; // A noncoincident minor arc has only one meridian-plane root.
      const S2Point direction = meridian_direction(bounds[side]);
      const S2Point plane(-direction.y(), direction.x(), 0);
      const double start = plane.DotProd(edge.v0);
      const double rate = plane.DotProd(tangent);
      if (start == 0 && rate == 0)
        continue; // Coincident spans retain their endpoint incidences.
      const double base = std::atan2(-start, rate);
      for (int turn = -1; turn <= 1; ++turn) {
        const double angle = base + turn * M_PI;
        if (!(angle > 0 && angle < length))
          continue;
        const S2Point point =
            std::cos(angle) * edge.v0 + std::sin(angle) * tangent;
        if (direction.DotProd(point) < 0)
          continue; // Opposite half of the same meridian plane.
        if (rectangle.lat().Contains(S2LatLng(point).lat().radians()))
          constructed(point, std::uint8_t(1 << side));
      }
    }
  }
  for (const int side : {1, 3}) {
    const double latitude = S1Angle::Degrees(bounds[side]).radians();
    if (std::fabs(latitude) == M_PI_2)
      continue;
    visit_latitude_contacts(edge, latitude, rectangle.lng(),
                            [&](const S2Point &point, std::uint8_t endpoint) {
                              // Retained endpoints were published once with all
                              // their side bits.
                              if (endpoint == 0)
                                constructed(point, std::uint8_t(1 << side));
                              return false;
                            });
  }
}

template <class Visit>
void visit_window_candidates(GometrySphericalSelectedQuery &selected,
                             const S2LatLngRect &rectangle, Visit visit) {
  auto &edges = zero_edges(selected);
  std::vector<S2CellId> covering;
  rectangle.GetCellUnionBound(&covering);
  std::set<std::pair<int, int>> visited;
  for (const auto id : covering) {
    const S2Cell cell(id);
    S2ClosestEdgeQuery::CellTarget target(cell);
    edges.VisitClosestEdges(
        &target, edges.options(),
        [&](const S2ClosestEdgeQuery::Result &result) {
          if (!visited.emplace(result.shape_id(), result.edge_id()).second)
            return true;
          const auto *shape = static_cast<const CanonicalShape *>(
              selected.index.shape(result.shape_id()));
          visit(shape->edge_nodes(result.edge_id()), edges.GetEdge(result));
          return true;
        });
  }
}

void collect_window_contacts(GometrySphericalSelectedQuery &selected,
                             const double *bounds) {
  selected.window_contacts.clear();
  const S2LatLngRect rectangle(S2LatLng::FromDegrees(bounds[1], bounds[0]),
                               S2LatLng::FromDegrees(bounds[3], bounds[2]));
  visit_window_candidates(
      selected, rectangle,
      [&](GometrySphericalEdge nodes, const S2Shape::Edge &edge) {
        append_window_contacts(selected.window_contacts, nodes, edge, rectangle,
                               bounds);
      });
}

bool edge_meets_rectangle(const S2Shape::Edge &edge,
                          const S2LatLngRect &rectangle) {
  if (rectangle.Contains(edge.v0) || rectangle.Contains(edge.v1))
    return true;
  if (edge.v0 == edge.v1)
    return false;
  if (!rectangle.lng().is_full() &&
      (S2LatLngRect::IntersectsLngEdge(edge.v0, edge.v1, rectangle.lat(),
                                       rectangle.lng().lo()) ||
       S2LatLngRect::IntersectsLngEdge(edge.v0, edge.v1, rectangle.lat(),
                                       rectangle.lng().hi())))
    return true;
  if (rectangle.lat().lo() != -M_PI_2 &&
      closed_latitude_contact(edge, rectangle.lat().lo(), rectangle.lng()))
    return true;
  return rectangle.lat().hi() != M_PI_2 &&
         closed_latitude_contact(edge, rectangle.lat().hi(), rectangle.lng());
}

// All candidate paths borrow the same source index. The caller refines actual
// edges; a conservative cell covering is never the final rectangle relation.
template <class Predicate>
bool any_rectangle_edge(GometrySphericalSelectedQuery &selected,
                        const S2LatLngRect &rectangle, bool area_only,
                        Predicate predicate) {
  auto &edges = zero_edges(selected);
  std::vector<S2CellId> covering;
  rectangle.GetCellUnionBound(&covering);
  const auto accept = [&](int id) {
    return !area_only || selected.index.shape(id)->dimension() == 2;
  };
  for (const auto id : covering) {
    const S2Cell cell(id);
    S2ClosestEdgeQuery::CellTarget target(cell);
    bool found = false;
    edges.VisitClosestEdges(
        &target, edges.options(),
        [&](const S2ClosestEdgeQuery::Result &result) {
          found = predicate(edges.GetEdge(result));
          return !found;
        },
        accept);
    if (found)
      return true;
  }
  return false;
}

bool intersects_rectangle(GometrySphericalSelectedQuery &selected,
                          const double *bounds) {
  if (selected.full())
    return true;
  if (selected.empty())
    return false;
  const S2LatLngRect rectangle(S2LatLng::FromDegrees(bounds[1], bounds[0]),
                               S2LatLng::FromDegrees(bounds[3], bounds[2]));
  if (!selected.bounds.Intersects(rectangle.PolarClosure()))
    return false;
  if (rectangle.is_full())
    return true;
  // A pole has one physical location. PolarClosure is sound for pruning above,
  // but must not widen the requested longitude wedge during refinement.
  if (bounds[1] == -90 && covers_point(selected, S2Point(0, 0, -1)))
    return true;
  if (bounds[3] == 90 && covers_point(selected, S2Point(0, 0, 1)))
    return true;
  if (bounds[1] == 90 || bounds[3] == -90)
    return false;
  for (int corner = 0; corner < 4; ++corner) {
    const auto vertex = rectangle.GetVertex(corner);
    if (std::fabs(vertex.lat().radians()) != M_PI_2 &&
        covers_point(selected, vertex.ToPoint()))
      return true;
  }
  if (covers_point(selected, rectangle.GetCenter().ToPoint()))
    return true;
  return any_rectangle_edge(selected, rectangle, false,
                            [&](const S2Shape::Edge &edge) {
                              return edge_meets_rectangle(edge, rectangle);
                            });
}

// Partition the original minor arc at longitude crossings and latitude roots
// and extrema. Open-interval samples distinguish entry from a corner touch or
// a coincident side; they do not construct another source graph.
bool edge_enters_rectangle(const S2Shape::Edge &edge,
                           const S2LatLngRect &rectangle) {
  if (rectangle.InteriorContains(edge.v0) ||
      rectangle.InteriorContains(edge.v1))
    return true;
  const S2Point normal = S2::RobustCrossProd(edge.v0, edge.v1).Normalize();
  const S2Point tangent = normal.CrossProd(edge.v0);
  const double angle =
      std::atan2(edge.v1.DotProd(tangent), edge.v1.DotProd(edge.v0));
  // Two endpoints, two longitude roots, four latitude roots, one extremum.
  std::array<double, 9> cuts{0.0, angle};
  std::size_t count = 2;
  const auto periodic = [&](double base, double period) {
    for (int turn = -1; turn <= 1; ++turn) {
      const double parameter = base + turn * period;
      if (parameter > 0 && parameter < angle) {
        cuts.at(count) = parameter;
        ++count;
      }
    }
  };
  if (!rectangle.lng().is_full()) {
    for (const double longitude :
         {rectangle.lng().lo(), rectangle.lng().hi()}) {
      const S2Point meridian(-std::sin(longitude), std::cos(longitude), 0);
      const double start = meridian.DotProd(edge.v0);
      const double rate = meridian.DotProd(tangent);
      if (start != 0 || rate != 0) {
        periodic(std::atan2(-start, rate), M_PI);
      }
    }
  }
  const double maximum = std::hypot(edge.v0.z(), tangent.z());
  if (maximum != 0) {
    const double high = std::atan2(tangent.z(), edge.v0.z());
    periodic(high, M_PI);
    const double radius = edge.v0.Norm();
    for (const double latitude : {rectangle.lat().lo(), rectangle.lat().hi()}) {
      const double level = radius * std::sin(latitude);
      if (std::fabs(level) <= maximum) {
        const double offset = std::acos(level / maximum);
        periodic(high - offset, 2 * M_PI);
        periodic(high + offset, 2 * M_PI);
      }
    }
  }
  std::sort(cuts.begin(), cuts.begin() + count);
  for (std::size_t i = 1; i < count; ++i) {
    const double parameter = cuts[i - 1] + (cuts[i] - cuts[i - 1]) * 0.5;
    if (parameter == cuts[i - 1] || parameter == cuts[i])
      continue;
    const S2Point probe =
        std::cos(parameter) * edge.v0 + std::sin(parameter) * tangent;
    if (rectangle.InteriorContains(probe))
      return true;
  }
  return false;
}

bool covers_rectangle(GometrySphericalSelectedQuery &selected,
                      const double *bounds) {
  if (selected.full())
    return true;
  // Construction adds occupied area first. Lower-dimensional support cannot
  // cover a positive-area rectangle.
  if (selected.empty() || selected.index.shape(0)->dimension() != 2)
    return false;
  const S2LatLngRect rectangle(S2LatLng::FromDegrees(bounds[1], bounds[0]),
                               S2LatLng::FromDegrees(bounds[3], bounds[2]));
  S2ContainsPointQuery area(&selected.index, S2VertexModel::CLOSED);
  if (!area.ShapeContains(0, rectangle.GetCenter().ToPoint()))
    return false;
  // With no selected area boundary in its connected open interior, occupancy
  // is constant there. Closed source support then contains its entire closure,
  // including any coincident rectangle sides and physical poles.
  return !any_rectangle_edge(selected, rectangle, true,
                             [&](const S2Shape::Edge &edge) {
                               return edge_enters_rectangle(edge, rectangle);
                             });
}

// Bound the actual selected primitives, not the index's cube-cell cover.
// RectBounder encloses complete minor arcs, including interior latitude
// extrema. Selected polygon interiors additionally require both pole tests.
S2LatLngRect selected_bounds(GometrySphericalSelectedQuery &selected) {
  if (selected.full())
    return S2LatLngRect::Full();
  S2LatLngRect bounds = S2LatLngRect::Empty();
  for (int shape_id = 0; shape_id != selected.index.num_shape_ids();
       ++shape_id) {
    const S2Shape &shape = *selected.index.shape(shape_id);
    for (int edge_id = 0; edge_id != shape.num_edges(); ++edge_id) {
      const auto edge = shape.edge(edge_id);
      S2LatLngRectBounder bounder;
      bounder.AddPoint(edge.v0);
      bounder.AddPoint(edge.v1);
      bounds = bounds.Union(bounder.GetBound());
    }
  }
  if (!selected.area.empty()) {
    S2ContainsPointQuery area(&selected.index, S2VertexModel::CLOSED);
    for (const double latitude : {-M_PI_2, M_PI_2}) {
      const S2Point pole(0, 0, latitude < 0 ? -1 : 1);
      if (area.ShapeContains(0, pole)) {
        bounds = bounds.Union(
            S2LatLngRect::FromPoint(S2LatLng::FromRadians(latitude, 0)));
      }
    }
  }
  return bounds.PolarClosure();
}

// Allocation failure follows the native allocator contract. Other failures
// remain observable and never turn into a successful candidate classification.
template <class F>
int query(GometrySphericalSelectedQuery &selected, F operation) noexcept {
  selected.error.clear();
  try {
    return operation();
  } catch (const std::bad_alloc &) {
    std::abort();
  } catch (const std::exception &error) {
    selected.error = error.what();
  } catch (...) {
    selected.error = "unknown spherical selected-query failure";
  }
  return -1;
}
} // namespace

extern "C" GometrySphericalSelectedQuery *gometry_spherical_selected_query(
    const GometrySphericalRay *rays, const GometrySphericalEdge *area,
    std::size_t area_count, const std::size_t *starts, std::size_t starts_count,
    std::uint8_t full, const GometrySphericalEdge *lines,
    std::size_t line_count, const std::uint32_t *points,
    std::size_t point_count) noexcept {
  auto selected = std::make_unique<GometrySphericalSelectedQuery>();
  query(*selected, [&]() {
    selected->area = copy(area, area_count);
    selected->starts = area_count == 0
                           ? std::vector<std::size_t>(full != 0 ? 2 : 1, 0)
                           : copy(starts, starts_count);
    selected->lines = copy(lines, line_count);
    selected->points.reserve(point_count);
    for (std::size_t i = 0; i < point_count; ++i) {
      selected->points.push_back({{points[i], points[i]}});
    }
    if (area_count != 0 || full != 0) {
      selected->index.Add(std::make_unique<CanonicalShape>(
          2, rays, selected->area, selected->starts));
    }
    if (line_count != 0) {
      selected->index.Add(std::make_unique<CanonicalShape>(
          1, rays, selected->lines, selected->starts));
    }
    if (point_count != 0) {
      selected->index.Add(std::make_unique<CanonicalShape>(
          0, rays, selected->points, selected->starts));
    }
    selected->bounds = selected_bounds(*selected);
    return 0;
  });
  return selected.release();
}

extern "C" void gometry_spherical_selected_query_drop(
    GometrySphericalSelectedQuery *selected) noexcept {
  delete selected;
}

extern "C" const char *gometry_spherical_selected_query_error(
    const GometrySphericalSelectedQuery *selected,
    std::size_t *count) noexcept {
  *count = selected->error.size();
  return selected->error.data();
}

extern "C" int gometry_spherical_selected_query_bounds_radians(
    const GometrySphericalSelectedQuery *selected, double *bounds) noexcept {
  const auto &rectangle = selected->bounds;
  if (rectangle.is_empty())
    return 0;
  bounds[0] = rectangle.lng().lo();
  bounds[1] = rectangle.lat().lo();
  bounds[2] = rectangle.lng().hi();
  bounds[3] = rectangle.lat().hi();
  return 1;
}

extern "C" int gometry_spherical_selected_query_point(
    GometrySphericalSelectedQuery *selected,
    const GometrySphericalRay *ray) noexcept {
  return query(*selected,
               [&]() { return int(covers_point(*selected, point(*ray))); });
}

extern "C" int gometry_spherical_selected_query_locate_point(
    GometrySphericalSelectedQuery *selected, const GometrySphericalRay *ray,
    GometrySphericalSelectedFeature *feature) noexcept {
  return query(*selected, [&]() {
    return int(locate_point(*selected, point(*ray), *feature));
  });
}

extern "C" int gometry_spherical_selected_query_intersects(
    GometrySphericalSelectedQuery *left,
    GometrySphericalSelectedQuery *right) noexcept {
  return query(*left, [&]() {
    if (left->empty() || right->empty())
      return 0;
    if (left->full() || right->full())
      return 1;
    return S2BooleanOperation::Intersects(left->index, right->index,
                                          closed_options()) ||
                   edge_supports_intersect(*left, *right)
               ? 1
               : 0;
  });
}

namespace {
// Called only after closed membership establishes that the point is occupied.
GometrySphericalSelectedFeature
feature_at(GometrySphericalSelectedQuery &selected, const S2Point &point) {
  GometrySphericalSelectedFeature feature;
  if (locate_point(selected, point, feature))
    return feature;
  throw std::logic_error("selected contact has no source feature");
}

bool covered_endpoint(const GometrySphericalSelectedQuery &source,
                      GometrySphericalSelectedQuery &target,
                      GometrySphericalRay &point,
                      GometrySphericalSelectedFeature &source_feature,
                      GometrySphericalSelectedFeature &target_feature) {
  for (int shape_id = 0; shape_id < source.index.num_shape_ids(); ++shape_id) {
    const auto *shape =
        static_cast<const CanonicalShape *>(source.index.shape(shape_id));
    if (shape == nullptr)
      continue;
    for (int edge_id = 0; edge_id < shape->num_edges(); ++edge_id) {
      const auto edge = shape->edge(edge_id);
      const auto nodes = shape->edge_nodes(edge_id);
      for (int end = 0; end != 2; ++end) {
        const S2Point &candidate = end == 0 ? edge.v0 : edge.v1;
        if (!covers_point(target, candidate))
          continue;
        point = {{candidate.x(), candidate.y(), candidate.z()}};
        source_feature = node_feature(nodes.endpoints[end]);
        target_feature = feature_at(target, candidate);
        return true;
      }
    }
  }
  return false;
}
} // namespace

extern "C" int gometry_spherical_selected_query_contact(
    GometrySphericalSelectedQuery *left, GometrySphericalSelectedQuery *right,
    GometrySphericalSelectedContact *contact) noexcept {
  return query(*left, [&]() {
    if (left->empty() || right->empty())
      return 0;
    if (left->full() && right->full()) {
      contact->point = {{1, 0, 0}};
      contact->left = {GometrySphericalSelectedFeatureKind::Interior, {0, 0}};
      contact->right = {GometrySphericalSelectedFeatureKind::Interior, {0, 0}};
      return 1;
    }
    if (covered_endpoint(*left, *right, contact->point, contact->left,
                         contact->right) ||
        covered_endpoint(*right, *left, contact->point, contact->right,
                         contact->left))
      return 1;
    bool found = false;
    s2shapeutil::VisitCrossingEdgePairs(
        left->index, right->index, s2shapeutil::CrossingType::INTERIOR,
        [&](const s2shapeutil::ShapeEdge &a, const s2shapeutil::ShapeEdge &b,
            bool interior) {
          if (!interior)
            return true;
          const auto *left_shape = static_cast<const CanonicalShape *>(
              left->index.shape(a.id().shape_id));
          const auto *right_shape = static_cast<const CanonicalShape *>(
              right->index.shape(b.id().shape_id));
          const auto left_nodes = left_shape->edge_nodes(a.id().edge_id);
          const auto right_nodes = right_shape->edge_nodes(b.id().edge_id);
          // S2's symbolic crossing rule may report collinear overlap as an
          // interior crossing. Use an actual shared endpoint instead of
          // constructing a fictitious intersection of coincident circles.
          for (int end = 0; end != 2; ++end) {
            const S2Point &candidate = end == 0 ? a.v0() : a.v1();
            if (s2pred::CompareEdgeDistance(candidate, b.v0(), b.v1(),
                                            S1ChordAngle::Zero()) == 0) {
              contact->point = {{candidate.x(), candidate.y(), candidate.z()}};
              contact->left = node_feature(left_nodes.endpoints[end]);
              contact->right = feature_at(*right, candidate);
              found = true;
              return false;
            }
          }
          for (int end = 0; end != 2; ++end) {
            const S2Point &candidate = end == 0 ? b.v0() : b.v1();
            if (s2pred::CompareEdgeDistance(candidate, a.v0(), a.v1(),
                                            S1ChordAngle::Zero()) == 0) {
              contact->point = {{candidate.x(), candidate.y(), candidate.z()}};
              contact->left = feature_at(*left, candidate);
              contact->right = node_feature(right_nodes.endpoints[end]);
              found = true;
              return false;
            }
          }
          if (s2pred::CompareEdgePairDistance(a.v0(), a.v1(), b.v0(), b.v1(),
                                              S1ChordAngle::Zero()) != 0)
            return true;
          const S2Point point =
              S2::GetIntersection(a.v0(), a.v1(), b.v0(), b.v1());
          contact->point = {{point.x(), point.y(), point.z()}};
          contact->left = edge_feature(left_nodes);
          contact->right = edge_feature(right_nodes);
          found = true;
          return false;
        });
    return found ? 1 : 0;
  });
}

extern "C" int gometry_spherical_selected_query_polygon(
    GometrySphericalSelectedQuery *selected, const GometrySphericalRay *rays,
    std::size_t count) noexcept {
  return query(*selected, [&]() {
    if (selected->full()) {
      return 2;
    }
    if (selected->empty()) {
      return 0;
    }
    std::vector<S2Point> vertices;
    vertices.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      vertices.push_back(point(rays[i]));
    }
    std::vector<S2LaxPolygonShape::Loop> loops;
    loops.push_back(std::move(vertices));
    MutableS2ShapeIndex target;
    target.Add(std::make_unique<S2LaxPolygonShape>(loops));
    const auto options = closed_options();
    // Boolean-output mode never constructs or snaps an output graph.
    if (S2BooleanOperation::Contains(selected->index, target, options)) {
      return 2;
    }
    if (S2BooleanOperation::Intersects(selected->index, target, options))
      return 1;
    // Closed vertex matching alone misses an isolated site or a shorter
    // collinear span in the interior of a cell edge. As for two selected
    // sources, test physical contact without snapping either endpoint.
    const auto *loop = target.shape(0);
    for (int i = 0; i < loop->num_edges(); ++i) {
      if (edge_meets_support(*selected, loop->edge(i)))
        return 1;
    }
    return 0;
  });
}

extern "C" int gometry_spherical_selected_query_rectangle_candidate(
    GometrySphericalSelectedQuery *selected, const double *bounds) noexcept {
  return query(*selected, [&]() {
    if (selected->full()) {
      return 2;
    }
    const auto rectangle =
        S2LatLngRect(S2LatLng::FromDegrees(bounds[1], bounds[0]),
                     S2LatLng::FromDegrees(bounds[3], bounds[2]))
            .PolarClosure();
    return selected->bounds.Intersects(rectangle) ? 1 : 0;
  });
}

extern "C" int gometry_spherical_selected_query_rectangle_enclosure(
    GometrySphericalSelectedQuery *selected, const double *bounds) noexcept {
  return query(*selected, [&]() {
    S2LatLngRect rectangle;
    if (!rectangle_enclosure(bounds, rectangle))
      return 1;
    if (selected->full())
      return 2;
    if (selected->empty())
      return 0;
    std::vector<S2CellId> covering;
    rectangle.GetCellUnionBound(&covering);
    if (covering.empty())
      return 1;
    // These predicates concern actual S2 cells, including their closed edges.
    // Contains may decline a barely contained cell; MayIntersect may admit a
    // barely disjoint one. Both uncertainties therefore keep the candidate.
    // The region borrows this same index; it neither copies source geometry
    // nor reconstructs cell boundaries from rounded corner directions.
    S2ShapeIndexRegion region(&selected->index);
    int relation = -1;
    for (const auto id : covering) {
      const S2Cell cell(id);
      const int next =
          region.Contains(cell) ? 2 : (region.MayIntersect(cell) ? 1 : 0);
      if (next == 1 || (relation != -1 && relation != next))
        return 1;
      relation = next;
    }
    return relation;
  });
}

extern "C" int gometry_spherical_selected_query_rectangle_intersects(
    GometrySphericalSelectedQuery *selected, const double *bounds) noexcept {
  return query(*selected,
               [&]() { return int(intersects_rectangle(*selected, bounds)); });
}

extern "C" int gometry_spherical_selected_query_rectangle_covers(
    GometrySphericalSelectedQuery *selected, const double *bounds) noexcept {
  return query(*selected,
               [&]() { return int(covers_rectangle(*selected, bounds)); });
}

extern "C" int gometry_spherical_selected_query_window_contacts(
    GometrySphericalSelectedQuery *selected, const double *bounds,
    const GometrySphericalWindowContact **contacts,
    std::size_t *count) noexcept {
  *contacts = nullptr;
  *count = 0;
  const int result = query(*selected, [&]() {
    collect_window_contacts(*selected, bounds);
    return 0;
  });
  if (result == 0) {
    *contacts = selected->window_contacts.data();
    *count = selected->window_contacts.size();
  }
  return result;
}

extern "C" int gometry_spherical_selected_query_window_candidate_edges(
    GometrySphericalSelectedQuery *selected, const double *bounds,
    const GometrySphericalRay *directions, const GometrySphericalEdge **edges,
    std::size_t *count) noexcept {
  *edges = nullptr;
  *count = 0;
  const int result = query(*selected, [&]() {
    auto &output = selected->window_candidate_edges;
    output.clear();
    const auto rectangle = represented_rectangle_enclosure(bounds, directions);
    visit_window_candidates(
        *selected, rectangle,
        [&](GometrySphericalEdge nodes, const S2Shape::Edge &) {
          output.push_back(nodes);
        });
    return 0;
  });
  if (result == 0) {
    *edges = selected->window_candidate_edges.data();
    *count = selected->window_candidate_edges.size();
  }
  return result;
}
