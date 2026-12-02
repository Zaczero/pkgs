// Semantic spherical noding with consumer-owned angular publication.
// Computational chart cuts are subdivisions of this frozen result, not inputs
// or snap targets of the source construction.
#include "bridge.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"

#include "s2/s2builder.h"
#include "s2/s2builder_graph.h"
#include "s2/s2builder_layer.h"
#include "s2/s2builderutil_get_snapped_winding_delta.h"
#include "s2/s2edge_crosser.h"
#include "s2/s2edge_crossings.h"
#include "s2/s2loop.h"
#include "s2/s2pointutil.h"
#include "s2/s2predicates.h"

static_assert(std::is_standard_layout_v<GometrySphericalSite>);
static_assert(std::is_standard_layout_v<GometrySphericalArc>);
static_assert(std::is_standard_layout_v<GometrySphericalEdge>);
static_assert(std::is_standard_layout_v<GometrySphericalRay>);
static_assert(std::is_standard_layout_v<GometrySphericalRingRange>);
static_assert(std::is_standard_layout_v<GometrySphericalWindingProbe>);
static_assert(sizeof(GometrySphericalSite) == 5 * sizeof(double));
static_assert(offsetof(GometrySphericalSite, ray) == 2 * sizeof(double));
static_assert(sizeof(GometrySphericalArc) == 2 * sizeof(GometrySphericalSite));
static_assert(sizeof(GometrySphericalEdge) == 2 * sizeof(std::uint32_t));
static_assert(sizeof(GometrySphericalRay) == 3 * sizeof(double));
static_assert(sizeof(GometrySphericalWindingProbe) == 6 * sizeof(double));
static_assert(offsetof(GometrySphericalWindingProbe, departure) ==
              3 * sizeof(double));
static_assert(offsetof(GometrySphericalRingRange, reference) ==
              2 * sizeof(std::size_t));
static_assert(offsetof(GometrySphericalRingRange, winding) ==
              2 * sizeof(std::size_t) + 3 * sizeof(double));
static_assert(offsetof(GometrySphericalRingRange, seeded) ==
              2 * sizeof(std::size_t) + 3 * sizeof(double) +
                  sizeof(std::int64_t));
static_assert(sizeof(GometrySphericalRingRange) ==
              ((offsetof(GometrySphericalRingRange, seeded) + sizeof(int) +
                alignof(GometrySphericalRingRange) - 1) /
               alignof(GometrySphericalRingRange)) *
                  alignof(GometrySphericalRingRange));

struct GometrySphericalConstruction {
  std::vector<GometrySphericalSite> sites;
  std::vector<GometrySphericalRay> rays;
  std::vector<GometrySphericalEdge> edges;
  std::vector<std::size_t> offsets;
  std::vector<std::uint32_t> sources;
  std::vector<GometrySphericalEdge> input_endpoints;
  GometrySphericalRay reference{{1, 0, 0}};
  std::vector<std::int64_t> windings;
  std::vector<std::int64_t> probe_windings;
  std::vector<std::uint8_t> ring_validity;
  std::string error;
};

namespace {
struct Key {
  std::uint64_t x;
  std::uint64_t y;
  std::uint64_t z;
  bool operator==(const Key &other) const noexcept {
    return x == other.x && y == other.y && z == other.z;
  }
  template <typename H> friend H AbslHashValue(H h, const Key &k) {
    return H::combine(std::move(h), k.x, k.y, k.z);
  }
};
using Sites = absl::flat_hash_map<Key, GometrySphericalSite>;
inline std::uint64_t canonical_double_bits(double v) noexcept {
  if (v == 0.0) {
    v = 0.0;
  }
  std::uint64_t bits = 0;
  std::memcpy(&bits, &v, sizeof(bits));
  return bits;
}
Key key(const S2Point &point) {
  return {canonical_double_bits(point.x()), canonical_double_bits(point.y()),
          canonical_double_bits(point.z())};
}
S2Point ray(const GometrySphericalSite &site) {
  return {site.ray[0], site.ray[1], site.ray[2]};
}

// The callback and its state exist only during this synchronous construction.
struct Publications {
  // Input sites can include explicitly source-bound conditioning waypoints.
  // Their original-record/interval roles remain with the caller's bindings.
  Sites retained;
  Sites generated;
  GometrySphericalPublish publish;
  void *context;
};

class CanonicalPublication final : public S2Builder::SnapFunction {
public:
  explicit CanonicalPublication(std::shared_ptr<Publications> sites)
      : sites_(std::move(sites)) {}
  S1Angle snap_radius() const override { return 8 * S2::kIntersectionError; }
  S1Angle min_vertex_separation() const override { return S1Angle::Zero(); }
  S1Angle min_edge_vertex_separation() const override {
    return S1Angle::Zero();
  }
  S2Point SnapPoint(const S2Point &point) const override {
    if (sites_->retained.find(key(point)) != sites_->retained.end() ||
        sites_->generated.find(key(point)) != sites_->generated.end())
      return point;
    const double direction[]{point.x(), point.y(), point.z()};
    GometrySphericalSite site{};
    if (sites_->publish(sites_->context, direction, &site) != 0)
      throw std::runtime_error("spherical angular publication failed");
    const auto result = ray(site);
    sites_->generated.emplace(key(result), site);
    return result;
  }
  std::unique_ptr<SnapFunction> Clone() const override {
    return std::make_unique<CanonicalPublication>(*this);
  }

private:
  std::shared_ptr<Publications> sites_;
};

void capture_sources(const S2Builder::Graph &graph,
                     GometrySphericalConstruction &output) {
  output.edges.reserve(graph.num_edges());
  output.offsets.reserve(static_cast<std::size_t>(graph.num_edges()) + 1);
  output.offsets.push_back(0);
  for (int edge = 0; edge < graph.num_edges(); ++edge) {
    const auto ends = graph.edge(edge);
    output.edges.push_back({{static_cast<std::uint32_t>(ends.first),
                             static_cast<std::uint32_t>(ends.second)}});
    for (const auto source : graph.input_edge_ids(edge))
      output.sources.push_back(static_cast<std::uint32_t>(source));
    output.offsets.push_back(output.sources.size());
  }
}

// KEEP retains each directed input chain. Recover every endpoint in one sorted
// incidence pass rather than scanning the entire graph separately per input.
void capture_input_endpoints(GometrySphericalConstruction &output,
                             std::size_t source_count) {
  output.input_endpoints.reserve(source_count);
  struct Incidence {
    std::uint32_t source;
    std::uint32_t vertex;
    int degree;
  };
  std::vector<Incidence> incidences;
  incidences.reserve(2 * output.sources.size());
  for (std::size_t edge = 0; edge < output.edges.size(); ++edge) {
    const auto &ends = output.edges[edge].endpoints;
    for (auto offset = output.offsets[edge]; offset < output.offsets[edge + 1];
         ++offset) {
      const auto source = output.sources[offset];
      incidences.push_back({source, ends[0], 1});
      incidences.push_back({source, ends[1], -1});
    }
  }
  std::sort(incidences.begin(), incidences.end(),
            [](const Incidence &a, const Incidence &b) {
              return std::pair(a.source, a.vertex) <
                     std::pair(b.source, b.vertex);
            });
  auto current = incidences.begin();
  while (current != incidences.end()) {
    const auto source = current->source;
    if (source != output.input_endpoints.size())
      throw std::runtime_error("spherical input chain is missing");
    std::optional<std::uint32_t> first, last;
    const auto lone_vertex = current->vertex;
    std::size_t vertices = 0;
    do {
      const auto vertex = current->vertex;
      std::int64_t degree = 0;
      do {
        degree += current->degree;
        ++current;
      } while (current != incidences.end() && current->source == source &&
               current->vertex == vertex);
      ++vertices;
      if (degree == 1 && !first)
        first = vertex;
      else if (degree == -1 && !last)
        last = vertex;
      else if (degree != 0)
        throw std::runtime_error("spherical input chain has inconsistent ends");
    } while (current != incidences.end() && current->source == source);
    if (!first && !last && vertices == 1)
      first = last = lone_vertex;
    if (!first || !last)
      throw std::runtime_error("spherical input chain has no consistent ends");
    output.input_endpoints.push_back({{*first, *last}});
  }
  if (output.input_endpoints.size() != source_count)
    throw std::runtime_error("spherical input chain is missing");
}

bool same_direction(const S2Point &a, const S2Point &b) {
  return s2pred::CompareDistance(a, b, S1ChordAngle::Zero()) == 0;
}

// A seeded reference is allowed to be antipodal to an actual semantic vertex.
// Transport through an orthogonal waypoint rather than adding a snap target.
int crossing(const S2Point &from, const S2Point &to, const S2Point &a,
             const S2Point &b) {
  if (same_direction(from, to))
    return 0;
  if (s2pred::CompareDistance(from, -to, S1ChordAngle::Zero()) == 0) {
    const auto middle = S2::Ortho(from);
    S2CopyingEdgeCrosser first(from, middle), last(middle, to);
    return first.SignedEdgeOrVertexCrossing(a, b) +
           last.SignedEdgeOrVertexCrossing(a, b);
  }
  S2CopyingEdgeCrosser crosser(from, to);
  return crosser.SignedEdgeOrVertexCrossing(a, b);
}

class CaptureConstruction final : public S2Builder::Layer {
public:
  CaptureConstruction(GometrySphericalConstruction &output,
                      const Publications &publications,
                      const S2Builder &builder, std::size_t source_count,
                      const GometrySphericalRingRange *rings,
                      std::size_t ring_count,
                      const GometrySphericalWindingProbe *probes,
                      std::size_t probe_count)
      : output_(output), publications_(publications), builder_(builder),
        source_count_(source_count), rings_(rings), ring_count_(ring_count),
        probes_(probes), probe_count_(probe_count) {}
  S2Builder::GraphOptions graph_options() const override {
    return {S2Builder::EdgeType::DIRECTED,
            S2Builder::GraphOptions::DegenerateEdges::KEEP,
            S2Builder::GraphOptions::DuplicateEdges::KEEP,
            S2Builder::GraphOptions::SiblingPairs::KEEP};
  }
  void Build(const S2Builder::Graph &graph, S2Error *error) override {
    output_.sites.reserve(graph.num_vertices());
    output_.rays.reserve(graph.num_vertices());
    for (const auto &point : graph.vertices()) {
      output_.rays.push_back({{point.x(), point.y(), point.z()}});
      const auto original = publications_.retained.find(key(point));
      const auto generated = publications_.generated.find(key(point));
      if (original != publications_.retained.end())
        output_.sites.push_back(original->second);
      else if (generated != publications_.generated.end())
        output_.sites.push_back(generated->second);
      else
        throw std::runtime_error("spherical semantic site has no publication");
    }
    capture_sources(graph, output_);
    capture_input_endpoints(output_, source_count_);
    if (source_count_ == 0)
      return;
    const auto reference =
        static_cast<int>(output_.input_endpoints.front().endpoints[0]);
    output_.reference = output_.rays[reference];
    capture_windings(graph, reference, error);
  }

private:
  void capture_windings(const S2Builder::Graph &graph, int reference,
                        S2Error *error) {
    if (ring_count_ == 0)
      return;
    output_.windings.reserve(ring_count_);
    output_.ring_validity.reserve(ring_count_);
    output_.probe_windings.reserve(probe_count_ * ring_count_);
    std::vector<int> source_ring(source_count_, -1);
    for (std::size_t ring = 0; ring < ring_count_; ++ring)
      for (auto source = rings_[ring].fragments[0];
           source < rings_[ring].fragments[1]; ++source)
        source_ring[source] = static_cast<int>(ring);
    std::vector<std::vector<int>> incident(ring_count_);
    for (int edge = 0; edge < graph.num_edges(); ++edge) {
      const auto ends = graph.edge(edge);
      if (ends.first == reference || ends.second == reference)
        for (const auto source : graph.input_edge_ids(edge))
          if (source_ring[source] >= 0)
            incident[source_ring[source]].push_back(edge);
    }
    const auto original_reference = builder_.input_edge(0).v0;
    const auto &constructed_reference = graph.vertex(reference);
    std::vector<S2Point> vertices;
    for (std::size_t ring = 0; ring < ring_count_; ++ring) {
      const auto &range = rings_[ring].fragments;
      vertices.clear();
      vertices.reserve(range[1] - range[0]);
      for (auto source = range[0]; source < range[1]; ++source) {
        const auto point = builder_.input_edge(static_cast<int>(source)).v0;
        if (vertices.empty() || vertices.back() != point)
          vertices.push_back(point);
      }
      if (vertices.size() > 1 && vertices.front() == vertices.back())
        vertices.pop_back();
      const S2Loop original(vertices, S2Debug::DISABLE);
      S2Error validity;
      output_.ring_validity.push_back(vertices.size() >= 3 &&
                                      !original.FindValidationError(&validity));
      const auto ignore = [&range](int source) {
        return static_cast<std::size_t>(source) < range[0] ||
               static_cast<std::size_t>(source) >= range[1];
      };
      const auto delta = s2builderutil::GetSnappedWindingDelta(
          original_reference, reference, incident[ring], ignore, builder_,
          graph, error);
      if (!error->ok())
        return;
      std::int64_t winding;
      if (rings_[ring].seeded) {
        const auto &seed = rings_[ring];
        const S2Point source_reference(seed.reference[0], seed.reference[1],
                                       seed.reference[2]);
        winding = seed.winding;
        for (auto source = range[0]; source < range[1]; ++source) {
          const auto edge = builder_.input_edge(static_cast<int>(source));
          winding +=
              crossing(source_reference, original_reference, edge.v0, edge.v1);
        }
      } else {
        winding = original.Contains(original_reference);
      }
      output_.windings.push_back(winding + delta);
    }
    // Consumer-owned germs evaluate only the settled semantic current. They
    // never enter the builder or its candidate-site pool.
    for (std::size_t probe = 0; probe < probe_count_; ++probe) {
      const auto &germ = probes_[probe];
      const S2Point position(germ.vertex.coordinates[0],
                             germ.vertex.coordinates[1],
                             germ.vertex.coordinates[2]);
      const S2Point departure(germ.departure.coordinates[0],
                              germ.departure.coordinates[1],
                              germ.departure.coordinates[2]);
      const auto reference_direction = S2::RefDir(position);
      const auto start = output_.probe_windings.size();
      output_.probe_windings.insert(output_.probe_windings.end(),
                                    output_.windings.begin(),
                                    output_.windings.end());
      for (int edge = 0; edge < graph.num_edges(); ++edge) {
        const auto ends = graph.edge(edge);
        const auto &a = graph.vertex(ends.first);
        const auto &b = graph.vertex(ends.second);
        const bool at_a = same_direction(a, position);
        const bool at_b = same_direction(b, position);
        const bool interior = !at_a && !at_b &&
                              s2pred::CompareEdgeDistance(
                                  position, a, b, S1ChordAngle::Zero()) == 0;
        int delta;
        if (interior)
          delta = crossing(constructed_reference, position, a, position) +
                  crossing(constructed_reference, position, position, b);
        else
          delta = crossing(constructed_reference, position, a, b);
        if (ends.first != ends.second) {
          if ((at_a || interior) &&
              s2pred::OrderedCCW(reference_direction, b, departure, position))
            ++delta;
          if ((at_b || interior) &&
              s2pred::OrderedCCW(reference_direction, a, departure, position))
            --delta;
        }
        for (const auto source : graph.input_edge_ids(edge))
          if (source_ring[source] >= 0)
            output_.probe_windings[start + source_ring[source]] += delta;
      }
    }
  }
  GometrySphericalConstruction &output_;
  const Publications &publications_;
  const S2Builder &builder_;
  std::size_t source_count_;
  const GometrySphericalRingRange *rings_;
  std::size_t ring_count_;
  const GometrySphericalWindingProbe *probes_;
  std::size_t probe_count_;
};
} // namespace

extern "C" GometrySphericalConstruction *gometry_spherical_construct(
    const GometrySphericalArc *arcs, std::size_t count,
    const GometrySphericalRingRange *rings, std::size_t ring_count,
    const GometrySphericalWindingProbe *probes, std::size_t probe_count,
    GometrySphericalPublish publish, void *context) noexcept {
  auto output = std::make_unique<GometrySphericalConstruction>();
  try {
    if (count > static_cast<std::size_t>(std::numeric_limits<int>::max()))
      throw std::length_error("spherical source-fragment IDs exceed int32");
    if (ring_count != 0 &&
        probe_count > std::numeric_limits<std::size_t>::max() / ring_count)
      throw std::length_error(
          "spherical winding probe rows exceed addressable size");
    auto sites = std::make_shared<Publications>();
    sites->publish = publish;
    sites->context = context;
    for (std::size_t i = 0; i < count; ++i)
      for (const auto &site : arcs[i].endpoints)
        sites->retained.emplace(key(ray(site)), site);
    const CanonicalPublication snap(sites);
    S2Builder::Options options(snap);
    options.set_split_crossing_edges(true);
    options.set_idempotent(false);
    S2Builder builder(options);
    builder.StartLayer(std::make_unique<CaptureConstruction>(
        *output, *sites, builder, count, rings, ring_count, probes,
        probe_count));
    for (std::size_t i = 0; i < count; ++i)
      builder.AddEdge(ray(arcs[i].endpoints[0]), ray(arcs[i].endpoints[1]));
    S2Error error;
    if (!builder.Build(&error))
      output->error = error.message();
  } catch (const std::bad_alloc &) {
    std::abort();
  } catch (const std::exception &error) {
    output->error = error.what();
  } catch (...) {
    output->error = "unknown spherical construction failure";
  }
  return output.release();
}

extern "C" void gometry_spherical_construction_drop(
    GometrySphericalConstruction *graph) noexcept {
  delete graph;
}
extern "C" const char *
gometry_spherical_construction_error(const GometrySphericalConstruction *graph,
                                     std::size_t *count) noexcept {
  *count = graph->error.size();
  return graph->error.data();
}

#define GOMETRY_BUFFER(name, member, type)                                     \
  extern "C" const type *gometry_spherical_construction_##name(                \
      const GometrySphericalConstruction *graph,                               \
      std::size_t *count) noexcept {                                           \
    *count = graph->member.size();                                             \
    return graph->member.data();                                               \
  }
GOMETRY_BUFFER(sites, sites, GometrySphericalSite)
GOMETRY_BUFFER(rays, rays, GometrySphericalRay)
GOMETRY_BUFFER(edges, edges, GometrySphericalEdge)
GOMETRY_BUFFER(offsets, offsets, std::size_t)
GOMETRY_BUFFER(sources, sources, std::uint32_t)
GOMETRY_BUFFER(input_endpoints, input_endpoints, GometrySphericalEdge)
GOMETRY_BUFFER(windings, windings, std::int64_t)
GOMETRY_BUFFER(probe_windings, probe_windings, std::int64_t)
GOMETRY_BUFFER(ring_validity, ring_validity, std::uint8_t)
#undef GOMETRY_BUFFER

extern "C" const GometrySphericalRay *gometry_spherical_construction_reference(
    const GometrySphericalConstruction *graph) noexcept {
  return &graph->reference;
}
