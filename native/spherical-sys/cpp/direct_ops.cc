// Direct S2 spherical point-in-region index and Boolean overlay operations.
#include "direct_ops.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "s2/mutable_s2shape_index.h"
#include "s2/s1angle.h"
#include "s2/s2boolean_operation.h"
#include "s2/s2builder.h"
#include "s2/s2builder_graph.h"
#include "s2/s2builder_layer.h"
#include "s2/s2builderutil_lax_polygon_layer.h"
#include "s2/s2builderutil_s2point_vector_layer.h"
#include "s2/s2builderutil_snap_functions.h"
#include "s2/s2contains_point_query.h"
#include "s2/s2debug.h"
#include "s2/s2edge_crosser.h"
#include "s2/s2edge_crossings.h"
#include "s2/s2error.h"
#include "s2/s2lax_polygon_shape.h"
#include "s2/s2lax_polyline_shape.h"
#include "s2/s2loop.h"
#include "s2/s2point_vector_shape.h"
#include "s2/s2polygon.h"
#include "s2/s2predicates.h"
#include "s2/s2shapeutil_visit_crossing_edge_pairs.h"

namespace {

constexpr std::uint8_t kLocExterior = 0;
constexpr std::uint8_t kLocBoundary = 1;
constexpr std::uint8_t kLocInterior = 2;

struct RayKey {
  std::uint64_t x;
  std::uint64_t y;
  std::uint64_t z;

  bool operator==(const RayKey &other) const noexcept {
    return x == other.x && y == other.y && z == other.z;
  }
  bool operator!=(const RayKey &other) const noexcept { return !(*this == other); }

  template <typename H> friend H AbslHashValue(H h, const RayKey &k) {
    return H::combine(std::move(h), k.x, k.y, k.z);
  }
};

struct DirEdge {
  RayKey a;
  RayKey b;

  bool operator==(const DirEdge &o) const noexcept {
    return a == o.a && b == o.b;
  }
  bool operator!=(const DirEdge &o) const noexcept { return !(*this == o); }

  template <typename H> friend H AbslHashValue(H h, const DirEdge &e) {
    return H::combine(std::move(h), e.a, e.b);
  }
};

inline std::uint64_t canonical_bits(double v) noexcept {
  // Normalize -0.0 to +0.0 so bitwise equality matches IEEE numeric equality.
  if (v == 0.0) {
    v = 0.0;
  }
  std::uint64_t bits = 0;
  std::memcpy(&bits, &v, sizeof(bits));
  return bits;
}

inline RayKey ray_key(const S2Point &p) noexcept {
  return {canonical_bits(p.x()), canonical_bits(p.y()), canonical_bits(p.z())};
}

inline RayKey ray_key_raw(const double c[3]) noexcept {
  return {canonical_bits(c[0]), canonical_bits(c[1]), canonical_bits(c[2])};
}

inline S2Point to_s2_point(const double c[3]) noexcept {
  return S2Point(c[0], c[1], c[2]);
}

inline bool point_on_open_minor_arc(const S2Point &a, const S2Point &b,
                                    const S2Point &p) noexcept {
  if (s2pred::UnperturbedSign(a, b, p) != 0) {
    return false;
  }
  return s2pred::CompareDistances(a, p, b) < 0 &&
         s2pred::CompareDistances(b, p, a) < 0;
}

inline bool point_on_closed_minor_arc(const S2Point &a, const S2Point &b,
                                      const S2Point &p) noexcept {
  if (p == a || p == b) {
    return true;
  }
  return point_on_open_minor_arc(a, b, p);
}

using Coords = std::array<double, 2>;

// Compact lookup table mapping unit ray keys back to exact authored input
// coordinates. Uses an inline linear array for small inputs (<= 32 sites) to
// avoid hash-table heap allocation on ordinary small overlays, seamlessly
// promoting to absl::flat_hash_map for larger polygons.
struct SiteMap {
  static constexpr std::size_t kSmallCap = 32;
  std::array<std::pair<RayKey, Coords>, kSmallCap> small{};
  std::size_t small_len = 0;
  bool use_hash = false;
  absl::flat_hash_map<RayKey, Coords> map;

  void reserve(std::size_t approx) {
    if (approx > kSmallCap) {
      use_hash = true;
      map.reserve(approx);
    }
  }

  void try_emplace(const RayKey &k, const Coords &c) {
    if (!use_hash) {
      for (std::size_t i = 0; i < small_len; ++i) {
        if (small[i].first == k) {
          return;
        }
      }
      if (small_len < kSmallCap) {
        small[small_len++] = {k, c};
        return;
      }
      use_hash = true;
      map.reserve(kSmallCap * 2);
      for (std::size_t i = 0; i < small_len; ++i) {
        map.try_emplace(small[i].first, small[i].second);
      }
    }
    map.try_emplace(k, c);
  }

  bool find_coords(const RayKey &k, Coords &out) const noexcept {
    if (!use_hash) {
      for (std::size_t i = 0; i < small_len; ++i) {
        if (small[i].first == k) {
          out = small[i].second;
          return true;
        }
      }
      return false;
    }
    if (const auto it = map.find(k); it != map.end()) {
      out = it->second;
      return true;
    }
    return false;
  }
};

void populate_index(const GometrySphericalDirectInput &input,
                    MutableS2ShapeIndex &index, SiteMap *site_map,
                    bool &has_area_edges, int &polygon_shape_count) {
  has_area_edges = false;
  polygon_shape_count = 0;
  if (input.is_full != 0) {
    std::vector<S2LaxPolygonShape::Loop> full_loops(1);
    index.Add(std::make_unique<S2LaxPolygonShape>(full_loops));
    polygon_shape_count = 1;
  } else if (input.polygon_offset_count > 1 && input.loop_offset_count > 1) {
    const std::size_t poly_count = input.polygon_offset_count - 1;
    for (std::size_t p = 0; p < poly_count; ++p) {
      const std::size_t lp_start = input.polygon_offsets[p];
      const std::size_t lp_end = input.polygon_offsets[p + 1];
      if (lp_start >= lp_end) {
        continue;
      }
      std::vector<S2LaxPolygonShape::Loop> loops;
      loops.reserve(lp_end - lp_start);
      for (std::size_t i = lp_start; i < lp_end; ++i) {
        const std::size_t start = input.loop_offsets[i];
        const std::size_t end = input.loop_offsets[i + 1];
        S2LaxPolygonShape::Loop loop;
        loop.reserve(end - start);
        for (std::size_t k = start; k < end; ++k) {
          const auto &site = input.loop_sites[k];
          const S2Point pt = to_s2_point(site.ray);
          loop.push_back(pt);
          if (site_map != nullptr) {
            site_map->try_emplace(
                ray_key(pt), Coords{site.coordinates[0], site.coordinates[1]});
          }
        }
        if (!loop.empty()) {
          has_area_edges = true;
        }
        loops.push_back(std::move(loop));
      }
      if (!loops.empty()) {
        index.Add(std::make_unique<S2LaxPolygonShape>(loops));
        ++polygon_shape_count;
      }
    }
  }

  if (input.line_offset_count > 1) {
    const std::size_t line_count = input.line_offset_count - 1;
    for (std::size_t i = 0; i < line_count; ++i) {
      const std::size_t start = input.line_offsets[i];
      const std::size_t end = input.line_offsets[i + 1];
      std::vector<S2Point> pts;
      pts.reserve(end - start);
      for (std::size_t k = start; k < end; ++k) {
        const auto &site = input.line_sites[k];
        const S2Point pt = to_s2_point(site.ray);
        pts.push_back(pt);
        if (site_map != nullptr) {
          site_map->try_emplace(ray_key(pt),
                                Coords{site.coordinates[0], site.coordinates[1]});
        }
      }
      if (pts.size() >= 2) {
        index.Add(std::make_unique<S2LaxPolylineShape>(pts));
      }
    }
  }

  if (input.point_count > 0) {
    std::vector<S2Point> pts;
    pts.reserve(input.point_count);
    for (std::size_t i = 0; i < input.point_count; ++i) {
      const auto &site = input.points[i];
      const S2Point pt = to_s2_point(site.ray);
      pts.push_back(pt);
      if (site_map != nullptr) {
        site_map->try_emplace(ray_key(pt),
                              Coords{site.coordinates[0], site.coordinates[1]});
      }
    }
    index.Add(std::make_unique<S2PointVectorShape>(std::move(pts)));
  }
}

// Assemble maximal undirected paths and closed cycles from a list of unique
// undirected edges over indexed vertices.
void assemble_undirected_chains(
    const std::vector<S2Point> &verts,
    const std::vector<std::pair<int, int>> &uedges,
    std::vector<std::vector<S2Point>> *polylines) {
  if (uedges.empty()) {
    return;
  }
  const int n_verts = static_cast<int>(verts.size());
  std::vector<std::vector<std::pair<int, std::size_t>>> adj(
      static_cast<std::size_t>(n_verts));
  for (std::size_t i = 0; i < uedges.size(); ++i) {
    const auto [u, v] = uedges[i];
    adj[static_cast<std::size_t>(u)].push_back({v, i});
    adj[static_cast<std::size_t>(v)].push_back({u, i});
  }

  std::vector<std::uint8_t> visited(uedges.size(), 0);
  auto trace_from = [&](int start_v, int next_v, std::size_t first_edge) {
    std::vector<S2Point> chain;
    chain.push_back(verts[static_cast<std::size_t>(start_v)]);
    visited[first_edge] = 1;
    int cur = next_v;
    chain.push_back(verts[static_cast<std::size_t>(cur)]);
    while (adj[static_cast<std::size_t>(cur)].size() == 2) {
      const auto &neighbors = adj[static_cast<std::size_t>(cur)];
      std::size_t chosen = 0;
      if (visited[neighbors[0].second] == 0) {
        chosen = 0;
      } else if (visited[neighbors[1].second] == 0) {
        chosen = 1;
      } else {
        break;
      }
      visited[neighbors[chosen].second] = 1;
      cur = neighbors[chosen].first;
      chain.push_back(verts[static_cast<std::size_t>(cur)]);
    }
    polylines->push_back(std::move(chain));
  };

  // Start paths from non-degree-2 vertices (endpoints & branch junctions).
  for (int v = 0; v < n_verts; ++v) {
    const auto &neighbors = adj[static_cast<std::size_t>(v)];
    if (neighbors.size() != 2) {
      for (const auto &[to, eid] : neighbors) {
        if (visited[eid] == 0) {
          trace_from(v, to, eid);
        }
      }
    }
  }

  // Remaining unvisited edges form pure closed cycles (all vertices deg == 2).
  for (int v = 0; v < n_verts; ++v) {
    for (const auto &[to, eid] : adj[static_cast<std::size_t>(v)]) {
      if (visited[eid] == 0) {
        trace_from(v, to, eid);
      }
    }
  }
}

// Custom layer for dimension 1 in S2BooleanOperation that preserves degenerate
// polyline crossings as residual points while assembling maximal non-degenerate
// undirected paths into polylines.
class PolylineAndDegenerateLayer final : public S2Builder::Layer {
public:
  PolylineAndDegenerateLayer(std::vector<std::vector<S2Point>> *polylines,
                             std::vector<S2Point> *points)
      : polylines_(polylines), points_(points) {}

  S2Builder::GraphOptions graph_options() const override {
    return S2Builder::GraphOptions(
        S2Builder::EdgeType::UNDIRECTED,
        S2Builder::GraphOptions::DegenerateEdges::KEEP,
        S2Builder::GraphOptions::DuplicateEdges::MERGE,
        S2Builder::GraphOptions::SiblingPairs::KEEP);
  }

  void Build(const S2Builder::Graph &g, S2Error * /*error*/) override {
    const int n_verts = g.num_vertices();
    const int n_edges = g.num_edges();
    if (n_edges == 0) {
      return;
    }

    std::vector<std::pair<int, int>> uedges;
    uedges.reserve(static_cast<std::size_t>(n_edges) / 2);
    for (int e = 0; e < n_edges; ++e) {
      const auto edge = g.edge(e);
      if (edge.first == edge.second) {
        points_->push_back(g.vertex(edge.first));
      } else if (edge.first < edge.second) {
        uedges.push_back(edge);
      }
    }
    if (uedges.empty()) {
      return;
    }

    std::vector<S2Point> verts;
    verts.reserve(static_cast<std::size_t>(n_verts));
    for (int v = 0; v < n_verts; ++v) {
      verts.push_back(g.vertex(v));
    }
    assemble_undirected_chains(verts, uedges, polylines_);
  }

private:
  std::vector<std::vector<S2Point>> *polylines_;
  std::vector<S2Point> *points_;
};

inline bool loop_has_turnback(const S2LaxPolygonShape &poly, int loop_id) {
  const int n = poly.num_loop_vertices(loop_id);
  for (int i = 0; i < n; ++i) {
    if (poly.loop_vertex(loop_id, i) ==
        poly.loop_vertex(loop_id, (i + 2) % n)) {
      return true;
    }
  }
  return false;
}

// Classify candidate >=3-vertex loops from LaxPolygonLayer into true 2D areal
// loops versus pure 1D sibling-cancelled loops (either self-retracing within a
// single loop or paired with an opposite loop, e.g. complementary octants).
// Returns false if a mixed 2D-with-whisker loop requires OriginalCells fallback.
bool partition_areal_and_sibling_loops(
    const S2LaxPolygonShape &poly, const std::vector<int> &candidate_loops,
    std::vector<int> &areal_loop_ids,
    std::vector<std::vector<S2Point>> &out_lines) {
  if (candidate_loops.empty()) {
    return true;
  }
  if (candidate_loops.size() == 1 && !loop_has_turnback(poly, candidate_loops[0])) {
    areal_loop_ids.push_back(candidate_loops[0]);
    return true;
  }

  std::size_t total_edges = 0;
  for (const int loop_id : candidate_loops) {
    total_edges += static_cast<std::size_t>(poly.num_loop_vertices(loop_id));
  }
  absl::flat_hash_map<DirEdge, int> counts;
  counts.reserve(total_edges);
  for (const int loop_id : candidate_loops) {
    const int n = poly.num_loop_vertices(loop_id);
    for (int i = 0; i < n; ++i) {
      const RayKey u = ray_key(poly.loop_vertex(loop_id, i));
      const RayKey v = ray_key(poly.loop_vertex(loop_id, (i + 1) % n));
      if (u != v) {
        ++counts[DirEdge{u, v}];
      }
    }
  }

  bool any_sibling = false;
  for (const auto &[edge, cnt] : counts) {
    if (cnt > 0 && counts.contains(DirEdge{edge.b, edge.a})) {
      any_sibling = true;
      break;
    }
  }
  if (!any_sibling) {
    areal_loop_ids.insert(areal_loop_ids.end(), candidate_loops.begin(),
                          candidate_loops.end());
    return true;
  }

  absl::flat_hash_map<RayKey, int> vert_ids;
  std::vector<S2Point> verts;
  absl::flat_hash_set<DirEdge> emitted;
  std::vector<std::pair<int, int>> uedges;
  auto intern = [&](const S2Point &pt, const RayKey &k) -> int {
    auto [it, inserted] = vert_ids.try_emplace(k, static_cast<int>(verts.size()));
    if (inserted) {
      verts.push_back(pt);
    }
    return it->second;
  };

  for (const int loop_id : candidate_loops) {
    const int n = poly.num_loop_vertices(loop_id);
    bool has_cancelled = false;
    bool has_uncancelled = false;
    for (int i = 0; i < n; ++i) {
      const RayKey u = ray_key(poly.loop_vertex(loop_id, i));
      const RayKey v = ray_key(poly.loop_vertex(loop_id, (i + 1) % n));
      if (u == v) {
        continue;
      }
      const auto fwd = counts.find(DirEdge{u, v});
      const auto rev = counts.find(DirEdge{v, u});
      if (rev != counts.end() && fwd != counts.end() &&
          rev->second == fwd->second) {
        has_cancelled = true;
      } else {
        has_uncancelled = true;
      }
    }
    if (has_cancelled && has_uncancelled) {
      // Mixed 2D loop with attached 1D whisker: delegate cleanly to fallback.
      return false;
    }
    if (!has_cancelled) {
      areal_loop_ids.push_back(loop_id);
    } else {
      for (int i = 0; i < n; ++i) {
        const S2Point u = poly.loop_vertex(loop_id, i);
        const S2Point v = poly.loop_vertex(loop_id, (i + 1) % n);
        const RayKey ku = ray_key(u);
        const RayKey kv = ray_key(v);
        if (ku == kv) {
          continue;
        }
        if (emitted.contains(DirEdge{kv, ku}) ||
            emitted.contains(DirEdge{ku, kv})) {
          continue;
        }
        emitted.insert(DirEdge{ku, kv});
        const int ui = intern(u, ku);
        const int vi = intern(v, kv);
        uedges.push_back({ui, vi});
      }
    }
  }
  assemble_undirected_chains(verts, uedges, &out_lines);
  return true;
}

GometrySphericalDirectVertex encode_vertex(const S2Point &pt,
                                           const SiteMap &site_map) noexcept {
  GometrySphericalDirectVertex v{};
  Coords coords{};
  if (site_map.find_coords(ray_key(pt), coords)) {
    v.coordinates[0] = coords[0];
    v.coordinates[1] = coords[1];
    v.ray[0] = pt.x();
    v.ray[1] = pt.y();
    v.ray[2] = pt.z();
    v.has_coordinates = 1;
  } else {
    v.coordinates[0] = 0.0;
    v.coordinates[1] = 0.0;
    v.ray[0] = pt.x();
    v.ray[1] = pt.y();
    v.ray[2] = pt.z();
    v.has_coordinates = 0;
  }
  return v;
}

// Check whether any polygon shape in `index` self-intersects or collides with
// another polygon shape. `s2shapeutil::FindSelfIntersection` asserts
// `index.num_shape_ids() == 1`, so multi-shape indexes must use
// `VisitCrossingEdgePairs`.
bool index_has_polygon_self_or_cross_intersection(MutableS2ShapeIndex &index,
                                                  int poly_count) {
  if (poly_count <= 0) {
    return false;
  }
  if (index.num_shape_ids() == 1) {
    S2Error err;
    return s2shapeutil::FindSelfIntersection(index, &err);
  }
  bool invalid = false;
  s2shapeutil::VisitCrossingEdgePairs(
      index, s2shapeutil::CrossingType::ALL,
      [&](const s2shapeutil::ShapeEdge &a, const s2shapeutil::ShapeEdge &b,
          bool is_interior) {
        const int sa = a.id().shape_id;
        const int sb = b.id().shape_id;
        if (sa >= poly_count || sb >= poly_count) {
          return true;
        }
        if (is_interior || sa != sb) {
          invalid = true;
          return false;
        }
        // Within a single polygon shape, only consecutive edges of the same
        // loop may share their common vertex.
        const S2Shape *shape = index.shape(sa);
        if (shape == nullptr) {
          invalid = true;
          return false;
        }
        const auto pa = shape->chain_position(a.id().edge_id);
        const auto pb = shape->chain_position(b.id().edge_id);
        if (pa.chain_id != pb.chain_id) {
          invalid = true;
          return false;
        }
        const int chain_len = shape->chain(pa.chain_id).length;
        const int diff =
            pa.offset > pb.offset ? pa.offset - pb.offset : pb.offset - pa.offset;
        if (diff != 1 && diff != chain_len - 1) {
          invalid = true;
          return false;
        }
        // Adjacent edges sharing both endpoints (duplicate/backtrack) are invalid.
        if (a.v0() == b.v1() && a.v1() == b.v0()) {
          invalid = true;
          return false;
        }
        if (a.v0() == b.v0() && a.v1() == b.v1()) {
          invalid = true;
          return false;
        }
        return true;
      });
  return invalid;
}

// Verify every holed polygon shape (`num_chains > 1`) satisfies our exact
// selected-side composition theorem:
//   1. Every hole cavity `E_i = Left(reverse(hole_i))` is strictly contained in
//      the shell region `R_0 = Left(shell)` (ruling out external, inverted, and
//      shell-covering holes even when `R_0` exceeds a hemisphere).
//   2. Distinct hole cavities are pairwise disjoint (`E_i ∩ E_j = ∅`).
// Precondition: `index_has_polygon_self_or_cross_intersection` already returned
// false and every polygon's loops have strictly unique vertices, so all loop
// boundaries are simple and pairwise disjoint.
bool validate_polygon_hole_nesting(const MutableS2ShapeIndex &index,
                                   int poly_count) {
  for (int sid = 0; sid < poly_count; ++sid) {
    const S2Shape *shape = index.shape(sid);
    if (shape == nullptr || shape->dimension() != 2) {
      continue;
    }
    const int num_chains = shape->num_chains();
    if (num_chains <= 1) {
      continue;
    }
    const auto *lax = static_cast<const S2LaxPolygonShape *>(shape);
    const int shell_n = lax->num_loop_vertices(0);
    if (shell_n < 3) {
      return false;
    }
    std::vector<S2Point> shell_verts;
    shell_verts.reserve(static_cast<std::size_t>(shell_n));
    for (int k = 0; k < shell_n; ++k) {
      shell_verts.push_back(lax->loop_vertex(0, k));
    }
    S2Loop shell(shell_verts, S2Debug::DISABLE);
    const S2Point shell_probe = shell.vertex(0);

    const int num_holes = num_chains - 1;
    std::vector<std::unique_ptr<S2Loop>> cavities;
    cavities.reserve(static_cast<std::size_t>(num_holes));
    for (int h = 1; h < num_chains; ++h) {
      const int hole_n = lax->num_loop_vertices(h);
      if (hole_n < 3) {
        return false;
      }
      std::vector<S2Point> rev_verts;
      rev_verts.reserve(static_cast<std::size_t>(hole_n));
      for (int k = hole_n - 1; k >= 0; --k) {
        rev_verts.push_back(lax->loop_vertex(h, k));
      }
      auto cavity = std::make_unique<S2Loop>(rev_verts, S2Debug::DISABLE);
      const S2Point hole_probe = cavity->vertex(0);
      if (!shell.Contains(hole_probe) || cavity->Contains(shell_probe)) {
        return false;
      }
      cavities.push_back(std::move(cavity));
    }

    if (num_holes > 1) {
      if (num_holes <= 32) {
        for (int i = 0; i < num_holes; ++i) {
          const S2Point pi = cavities[static_cast<std::size_t>(i)]->vertex(0);
          for (int j = i + 1; j < num_holes; ++j) {
            const S2Point pj =
                cavities[static_cast<std::size_t>(j)]->vertex(0);
            if (cavities[static_cast<std::size_t>(j)]->Contains(pi) ||
                cavities[static_cast<std::size_t>(i)]->Contains(pj)) {
              return false;
            }
          }
        }
      } else {
        MutableS2ShapeIndex cavity_index;
        for (int i = 0; i < num_holes; ++i) {
          cavity_index.Add(std::make_unique<S2Loop::Shape>(
              cavities[static_cast<std::size_t>(i)].get()));
        }
        S2ContainsPointQuery query(&cavity_index);
        for (int i = 0; i < num_holes; ++i) {
          const S2Point pi = cavities[static_cast<std::size_t>(i)]->vertex(0);
          bool nested = false;
          query.VisitContainingShapeIds(pi, [&](int hit) {
            if (hit != i) {
              nested = true;
              return false;
            }
            return true;
          });
          if (nested) {
            return false;
          }
        }
      }
    }
  }
  return true;
}

} // namespace

struct GometrySphericalPointIndex {
  MutableS2ShapeIndex index;
  absl::flat_hash_set<RayKey> line_boundaries;
  absl::flat_hash_set<RayKey> points;
  std::size_t heap_bytes = 0;
  bool is_full = false;
  bool has_polygons = false;
  bool has_lines = false;
  bool has_points = false;
};

struct GometrySphericalBooleanResult {
  std::vector<GometrySphericalDirectVertex> vertices;
  std::vector<std::size_t> ring_offsets;
  std::vector<std::size_t> polygon_offsets;
  std::vector<std::size_t> line_offsets;
  std::size_t points_start = 0;
  std::uint8_t is_full = 0;
};

namespace {

// Exact Sutherland-Hodgman half-space intersection for two strictly convex,
// single-loop, small (<= 16 vertex) spherical polygons without building S2
// shape indexes or S2Builder graphs. Returns false to fall back to
// S2BooleanOperation on any non-convex, large, multi-loop, or exact
// boundary-touching configuration.
bool try_convex_polygon_intersection(
    const GometrySphericalDirectInput &left,
    const GometrySphericalDirectInput &right,
    std::unique_ptr<GometrySphericalBooleanResult> &out_result) {
  if (left.is_full != 0 || right.is_full != 0 || left.polygon_offset_count != 2 ||
      right.polygon_offset_count != 2 || left.loop_offset_count != 2 ||
      right.loop_offset_count != 2 || left.line_offset_count > 1 ||
      right.line_offset_count > 1 || left.point_count != 0 ||
      right.point_count != 0) {
    return false;
  }
  const std::size_t a_start = left.loop_offsets[0];
  const std::size_t a_end = left.loop_offsets[1];
  const std::size_t b_start = right.loop_offsets[0];
  const std::size_t b_end = right.loop_offsets[1];
  const std::size_t na = a_end - a_start;
  const std::size_t nb = b_end - b_start;
  constexpr std::size_t kMaxConvexVerts = 16;
  if (na < 3 || na > kMaxConvexVerts || nb < 3 || nb > kMaxConvexVerts) {
    return false;
  }

  struct ClipVertex {
    S2Point pt;
    double coords[2];
    std::uint8_t has_coords;
    // Outgoing edge tag: -1 if on an original edge of `left`, or 0..nb-1 if on
    // edge `e` of `right`. Allows exact recovery of `right`'s original vertices.
    int out_b_edge;
  };

  std::array<ClipVertex, kMaxConvexVerts> a_verts;
  std::array<ClipVertex, kMaxConvexVerts> b_verts;
  for (std::size_t i = 0; i < na; ++i) {
    const auto &s = left.loop_sites[a_start + i];
    a_verts[i] = {to_s2_point(s.ray), {s.coordinates[0], s.coordinates[1]}, 1, -1};
  }
  for (std::size_t i = 0; i < nb; ++i) {
    const auto &s = right.loop_sites[b_start + i];
    b_verts[i] = {to_s2_point(s.ray),
                  {s.coordinates[0], s.coordinates[1]},
                  1,
                  static_cast<int>(i)};
  }

  // Certify strict CCW convexity in an open hemisphere for both loops:
  // every other vertex must lie strictly left of every directed edge.
  for (std::size_t i = 0; i < na; ++i) {
    const S2Point &u = a_verts[i].pt;
    const S2Point &v = a_verts[(i + 1) % na].pt;
    for (std::size_t j = 0; j < na; ++j) {
      if (j == i || j == (i + 1) % na) {
        continue;
      }
      if (s2pred::UnperturbedSign(u, v, a_verts[j].pt) <= 0) {
        return false;
      }
    }
  }
  for (std::size_t i = 0; i < nb; ++i) {
    const S2Point &u = b_verts[i].pt;
    const S2Point &v = b_verts[(i + 1) % nb].pt;
    for (std::size_t j = 0; j < nb; ++j) {
      if (j == i || j == (i + 1) % nb) {
        continue;
      }
      if (s2pred::UnperturbedSign(u, v, b_verts[j].pt) <= 0) {
        return false;
      }
    }
  }

  // Exact Sutherland-Hodgman clipping against each edge half-space of `right`.
  // Clipping two convex polygons with <= 16 vertices produces at most 32 vertices.
  std::array<ClipVertex, 2 * kMaxConvexVerts> buf_a;
  std::array<ClipVertex, 2 * kMaxConvexVerts> buf_b;
  std::size_t cur_len = na;
  for (std::size_t i = 0; i < na; ++i) {
    buf_a[i] = a_verts[i];
  }
  ClipVertex *cur = buf_a.data();
  ClipVertex *next = buf_b.data();

  auto intersect_edge = [&](const ClipVertex &ci, const ClipVertex &cj,
                            std::size_t e, int next_out_b_edge) -> ClipVertex {
    const int src_b = ci.out_b_edge;
    if (src_b >= 0) {
      const std::size_t sb = static_cast<std::size_t>(src_b);
      if ((sb + 1) % nb == e) {
        ClipVertex v = b_verts[e];
        v.out_b_edge = next_out_b_edge;
        return v;
      }
      if ((e + 1) % nb == sb) {
        ClipVertex v = b_verts[(e + 1) % nb];
        v.out_b_edge = next_out_b_edge;
        return v;
      }
    }
    const S2Point x = S2::GetIntersection(ci.pt, cj.pt, b_verts[e].pt,
                                          b_verts[(e + 1) % nb].pt);
    return {x, {0.0, 0.0}, 0, next_out_b_edge};
  };

  for (std::size_t e = 0; e < nb; ++e) {
    const S2Point &b0 = b_verts[e].pt;
    const S2Point &b1 = b_verts[(e + 1) % nb].pt;
    std::array<int, 2 * kMaxConvexVerts> signs;
    bool any_pos = false;
    for (std::size_t i = 0; i < cur_len; ++i) {
      const int s = s2pred::UnperturbedSign(b0, b1, cur[i].pt);
      if (s == 0) {
        // Exact boundary vertex/edge coincidence: let S2BooleanOperation handle it.
        return false;
      }
      signs[i] = s;
      any_pos |= (s > 0);
    }
    if (!any_pos) {
      // Strictly separated by great circle (b0, b1): proven empty intersection.
      auto res = std::make_unique<GometrySphericalBooleanResult>();
      res->polygon_offsets.push_back(0);
      res->ring_offsets.push_back(0);
      res->line_offsets.push_back(0);
      res->points_start = 0;
      out_result = std::move(res);
      return true;
    }

    std::size_t next_len = 0;
    for (std::size_t i = 0; i < cur_len; ++i) {
      const std::size_t j = (i + 1) % cur_len;
      const int si = signs[i];
      const int sj = signs[j];
      if (si > 0 && sj > 0) {
        if (next_len >= buf_a.size()) {
          return false;
        }
        next[next_len++] = cur[j];
      } else if (si > 0 && sj < 0) {
        if (next_len >= buf_a.size()) {
          return false;
        }
        next[next_len++] =
            intersect_edge(cur[i], cur[j], e, static_cast<int>(e));
      } else if (si < 0 && sj > 0) {
        if (next_len + 2 > buf_a.size()) {
          return false;
        }
        next[next_len++] = intersect_edge(cur[i], cur[j], e, cur[i].out_b_edge);
        next[next_len++] = cur[j];
      }
    }
    cur_len = next_len;
    std::swap(cur, next);
    if (cur_len < 3) {
      return false;
    }
  }

  // Verify the output loop has no consecutive duplicate vertices and remains
  // strictly positively oriented (guards against numerical snap collapse).
  for (std::size_t i = 0; i < cur_len; ++i) {
    const std::size_t j = (i + 1) % cur_len;
    const std::size_t k = (i + 2) % cur_len;
    if (cur[i].pt == cur[j].pt ||
        s2pred::UnperturbedSign(cur[i].pt, cur[j].pt, cur[k].pt) <= 0) {
      return false;
    }
  }

  // Also check if any surviving vertex matches a `right` vertex (impossible
  // since signs != 0, so only `left` vertices keep original coordinates).
  auto res = std::make_unique<GometrySphericalBooleanResult>();
  res->vertices.reserve(cur_len);
  for (std::size_t i = 0; i < cur_len; ++i) {
    GometrySphericalDirectVertex v{};
    v.coordinates[0] = cur[i].coords[0];
    v.coordinates[1] = cur[i].coords[1];
    v.ray[0] = cur[i].pt.x();
    v.ray[1] = cur[i].pt.y();
    v.ray[2] = cur[i].pt.z();
    v.has_coordinates = cur[i].has_coords;
    res->vertices.push_back(v);
  }
  res->ring_offsets.push_back(0);
  res->ring_offsets.push_back(cur_len);
  res->polygon_offsets.push_back(0);
  res->polygon_offsets.push_back(1);
  res->line_offsets.push_back(0);
  res->points_start = cur_len;
  out_result = std::move(res);
  return true;
}

} // namespace

extern "C" {

GometrySphericalPointIndex *gometry_spherical_point_index_build(
    const GometrySphericalDirectInput *input, int *status) noexcept {
  if (status != nullptr) {
    *status = 2;
  }
  if (input == nullptr) {
    return nullptr;
  }
  try {
    // 1D spherical linework requires exact algebraic great-circle incidence
    // (e.g. non-cardinal meridians where 53-bit unit rays have ~1e-17 normal
    // error). Delegate targets with lines to the exact OriginalAtlas.
    if (input->line_offset_count > 1) {
      if (status != nullptr) {
        *status = 1;
      }
      return nullptr;
    }

    auto out = std::make_unique<GometrySphericalPointIndex>();
    out->is_full = input->is_full != 0;
    out->has_polygons = out->is_full || input->loop_offset_count > 1;
    out->has_lines = input->line_offset_count > 1;
    out->has_points = input->point_count > 0;

    bool has_area_edges = false;
    int polygon_shape_count = 0;
    populate_index(*input, out->index, nullptr, has_area_edges,
                   polygon_shape_count);

    if (input->line_boundary_count > 0) {
      out->line_boundaries.reserve(input->line_boundary_count);
      for (std::size_t i = 0; i < input->line_boundary_count; ++i) {
        out->line_boundaries.insert(
            ray_key_raw(input->line_boundaries[i].coordinates));
      }
    }
    if (input->point_count > 0) {
      out->points.reserve(input->point_count);
      for (std::size_t i = 0; i < input->point_count; ++i) {
        out->points.insert(ray_key_raw(input->points[i].ray));
      }
    }

    out->index.ForceBuild();

    if (has_area_edges &&
        (index_has_polygon_self_or_cross_intersection(out->index,
                                                      polygon_shape_count) ||
         !validate_polygon_hole_nesting(out->index, polygon_shape_count))) {
      if (status != nullptr) {
        *status = 1; // Self-intersection or overlapping polygon edges: fall back.
      }
      return nullptr;
    }

    out->heap_bytes =
        sizeof(GometrySphericalPointIndex) + out->index.SpaceUsed() +
        out->line_boundaries.capacity() * sizeof(RayKey) +
        out->points.capacity() * sizeof(RayKey);

    if (status != nullptr) {
      *status = 0;
    }
    return out.release();
  } catch (const std::bad_alloc &) {
    std::abort();
  } catch (...) {
    if (status != nullptr) {
      *status = 2;
    }
    return nullptr;
  }
}

void gometry_spherical_point_index_drop(
    GometrySphericalPointIndex *index) noexcept {
  delete index;
}

std::size_t gometry_spherical_point_index_heap_bytes(
    const GometrySphericalPointIndex *index) noexcept {
  return index != nullptr ? index->heap_bytes : 0;
}

void gometry_spherical_point_index_locate_batch(
    const GometrySphericalPointIndex *index, const GometrySphericalRay *rays,
    std::size_t count, std::uint8_t *out_locations) noexcept {
  if (index == nullptr || count == 0 || rays == nullptr ||
      out_locations == nullptr) {
    return;
  }
  if (index->is_full) {
    std::memset(out_locations, kLocInterior, count);
    return;
  }
  if (index->index.num_shape_ids() == 0) {
    std::memset(out_locations, kLocExterior, count);
    return;
  }

  MutableS2ShapeIndex::Iterator it(&index->index);
  const bool polygon_only =
      index->has_polygons && !index->has_lines && !index->has_points;

  if (polygon_only) {
    for (std::size_t i = 0; i < count; ++i) {
      const S2Point p = to_s2_point(rays[i].coordinates);
      if (!it.Locate(p)) {
        out_locations[i] = kLocExterior;
        continue;
      }
      const S2ShapeIndexCell &cell = it.cell();
      const int num_clipped = cell.num_clipped();
      std::uint8_t loc = kLocExterior;
      for (int s = 0; s < num_clipped; ++s) {
        const S2ClippedShape &clipped = cell.clipped(s);
        const int num_edges = clipped.num_edges();
        if (num_edges == 0) {
          if (clipped.contains_center()) {
            loc = kLocInterior;
            break;
          }
          continue;
        }
        const S2Shape &shape = *index->index.shape(clipped.shape_id());
        bool inside = clipped.contains_center();
        bool on_boundary = false;
        S2CopyingEdgeCrosser crosser(it.id().ToPoint(), p);
        for (int e_idx = 0; e_idx < num_edges; ++e_idx) {
          const auto edge = shape.edge(clipped.edge(e_idx));
          if (point_on_closed_minor_arc(edge.v0, edge.v1, p)) {
            on_boundary = true;
            break;
          }
          int sign = crosser.CrossingSign(edge.v0, edge.v1);
          if (sign < 0) {
            continue;
          }
          if (sign == 0) {
            sign = S2::VertexCrossing(crosser.a(), crosser.b(), edge.v0,
                                      edge.v1);
          }
          inside ^= (sign != 0);
        }
        if (on_boundary) {
          loc = kLocBoundary;
        } else if (inside) {
          loc = kLocInterior;
          break;
        }
      }
      out_locations[i] = loc;
    }
    return;
  }

  // General mixed-dimension (polygons + lines + points) query loop.
  for (std::size_t i = 0; i < count; ++i) {
    const S2Point p = to_s2_point(rays[i].coordinates);
    bool in_area = false;
    bool on_area_boundary = false;
    bool on_line_interior = false;
    bool on_line_boundary = false;
    bool on_point = index->has_points && index->points.contains(ray_key(p));

    if (it.Locate(p)) {
      const S2ShapeIndexCell &cell = it.cell();
      const int num_clipped = cell.num_clipped();
      for (int s = 0; s < num_clipped; ++s) {
        const S2ClippedShape &clipped = cell.clipped(s);
        const S2Shape &shape = *index->index.shape(clipped.shape_id());
        const int dim = shape.dimension();
        if (dim == 2) {
          const int num_edges = clipped.num_edges();
          if (num_edges == 0) {
            if (clipped.contains_center()) {
              in_area = true;
              break;
            }
            continue;
          }
          bool inside = clipped.contains_center();
          bool on_boundary = false;
          S2CopyingEdgeCrosser crosser(it.id().ToPoint(), p);
          for (int e_idx = 0; e_idx < num_edges; ++e_idx) {
            const auto edge = shape.edge(clipped.edge(e_idx));
            if (point_on_closed_minor_arc(edge.v0, edge.v1, p)) {
              on_boundary = true;
              break;
            }
            int sign = crosser.CrossingSign(edge.v0, edge.v1);
            if (sign < 0) {
              continue;
            }
            if (sign == 0) {
              sign = S2::VertexCrossing(crosser.a(), crosser.b(), edge.v0,
                                        edge.v1);
            }
            inside ^= (sign != 0);
          }
          if (on_boundary) {
            on_area_boundary = true;
          } else if (inside) {
            in_area = true;
            break;
          }
        } else if (dim == 1 && !on_line_interior) {
          const int num_edges = clipped.num_edges();
          for (int e_idx = 0; e_idx < num_edges; ++e_idx) {
            const auto edge = shape.edge(clipped.edge(e_idx));
            if (point_on_closed_minor_arc(edge.v0, edge.v1, p)) {
              if (index->line_boundaries.contains(ray_key(p))) {
                on_line_boundary = true;
              } else {
                on_line_interior = true;
              }
              break;
            }
          }
        }
      }
    }

    if (in_area) {
      out_locations[i] = kLocInterior;
    } else if (on_area_boundary) {
      out_locations[i] = kLocBoundary;
    } else if (on_line_interior) {
      out_locations[i] = kLocInterior;
    } else if (on_line_boundary) {
      out_locations[i] = kLocBoundary;
    } else if (on_point) {
      out_locations[i] = kLocInterior;
    } else {
      out_locations[i] = kLocExterior;
    }
  }
}

GometrySphericalBooleanResult *gometry_spherical_boolean_op(
    std::uint8_t op, const GometrySphericalDirectInput *left,
    const GometrySphericalDirectInput *right, int *status) noexcept {
  if (status != nullptr) {
    *status = 2;
  }
  if (left == nullptr || right == nullptr) {
    return nullptr;
  }
  S2BooleanOperation::OpType op_type;
  switch (op) {
  case 0:
    op_type = S2BooleanOperation::OpType::INTERSECTION;
    break;
  case 1:
    op_type = S2BooleanOperation::OpType::UNION;
    break;
  case 2:
    op_type = S2BooleanOperation::OpType::DIFFERENCE;
    break;
  case 3:
    op_type = S2BooleanOperation::OpType::SYMMETRIC_DIFFERENCE;
    break;
  default:
    return nullptr;
  }

  try {
    // 1D spherical linework requires exact algebraic great-circle incidence
    // with OriginalAtlas; keep the direct S2 fast path for polygonal/puntal ops.
    if (left->line_offset_count > 1 || right->line_offset_count > 1) {
      if (status != nullptr) {
        *status = 1;
      }
      return nullptr;
    }

    if (op == 0) {
      std::unique_ptr<GometrySphericalBooleanResult> fast_result;
      if (try_convex_polygon_intersection(*left, *right, fast_result)) {
        if (status != nullptr) {
          *status = 0;
        }
        return fast_result.release();
      }
    }

    MutableS2ShapeIndex index_a;
    MutableS2ShapeIndex index_b;
    SiteMap original_sites;
    const std::size_t approx_sites = left->loop_site_count +
                                     left->line_site_count + left->point_count +
                                     right->loop_site_count +
                                     right->line_site_count + right->point_count;
    original_sites.reserve(approx_sites);

    bool a_has_area = false;
    bool b_has_area = false;
    int a_poly_count = 0;
    int b_poly_count = 0;
    populate_index(*left, index_a, &original_sites, a_has_area, a_poly_count);
    populate_index(*right, index_b, &original_sites, b_has_area, b_poly_count);

    auto polygons_valid_for_boolean = [](MutableS2ShapeIndex &idx,
                                         bool has_area, int poly_count) {
      if (!has_area) {
        return true;
      }
      // Fast O(1) self-intersection proof for single simple 3- or 4-vertex
      // loops without forcing an extra index sweep before S2BooleanOperation.
      if (poly_count == 1 && idx.num_shape_ids() == 1) {
        const S2Shape *shape = idx.shape(0);
        if (shape != nullptr && shape->num_chains() == 1) {
          const int n = shape->num_edges();
          if (n == 3) {
            // Three distinct non-antipodal vertices cannot self-intersect.
            const auto e0 = shape->edge(0);
            const auto e1 = shape->edge(1);
            return s2pred::UnperturbedSign(e0.v0, e0.v1, e1.v1) != 0;
          }
          if (n == 4) {
            const auto e0 = shape->edge(0);
            const auto e1 = shape->edge(1);
            const auto e2 = shape->edge(2);
            const auto e3 = shape->edge(3);
            if (e0.v0 == e2.v0 || e1.v0 == e3.v0) {
              return false;
            }
            return S2::CrossingSign(e0.v0, e0.v1, e2.v0, e2.v1) < 0 &&
                   S2::CrossingSign(e1.v0, e1.v1, e3.v0, e3.v1) < 0;
          }
        }
      }
      if (index_has_polygon_self_or_cross_intersection(idx, poly_count)) {
        return false;
      }
      if (!validate_polygon_hole_nesting(idx, poly_count)) {
        return false;
      }
      if (poly_count <= 1) {
        return true;
      }
      // Verify no polygon shape is nested inside another polygon shape in the
      // same operand (S2BooleanOperation requires disjoint polygon interiors).
      // Probe one vertex per loop (shell and holes) so any overlapping holed
      // shapes with disjoint boundaries are always caught.
      S2ContainsPointQuery query(&idx);
      for (int sid = 0; sid < poly_count; ++sid) {
        const S2Shape *shape = idx.shape(sid);
        if (shape == nullptr || shape->dimension() != 2 ||
            shape->num_edges() == 0) {
          continue;
        }
        const auto *lax = static_cast<const S2LaxPolygonShape *>(shape);
        const int num_chains = lax->num_loops();
        for (int c = 0; c < num_chains; ++c) {
          if (lax->num_loop_vertices(c) == 0) {
            continue;
          }
          const S2Point probe = lax->loop_vertex(c, 0);
          bool nested = false;
          query.VisitContainingShapeIds(probe, [&](int hit) {
            if (hit != sid && hit < poly_count) {
              nested = true;
              return false;
            }
            return true;
          });
          if (nested) {
            return false;
          }
        }
      }
      return true;
    };

    if (!polygons_valid_for_boolean(index_a, a_has_area, a_poly_count) ||
        !polygons_valid_for_boolean(index_b, b_has_area, b_poly_count)) {
      if (status != nullptr) {
        *status = 1;
      }
      return nullptr;
    }

    std::vector<S2Point> out_points;
    std::vector<std::vector<S2Point>> out_polylines;
    S2LaxPolygonShape out_lax_poly;

    S2BooleanOperation::Options options;
    options.set_polygon_model(S2BooleanOperation::PolygonModel::CLOSED);
    options.set_polyline_model(S2BooleanOperation::PolylineModel::CLOSED);
    options.set_polyline_loops_have_boundaries(true);
    options.set_split_all_crossing_polyline_edges(true);
    options.set_snap_function(
        s2builderutil::IdentitySnapFunction(S1Angle::Zero()));

    s2builderutil::S2PointVectorLayer::Options point_opts;
    point_opts.set_duplicate_edges(
        S2Builder::GraphOptions::DuplicateEdges::MERGE);

    s2builderutil::LaxPolygonLayer::Options poly_opts(
        S2Builder::EdgeType::DIRECTED);
    poly_opts.set_degenerate_boundaries(
        s2builderutil::LaxPolygonLayer::Options::DegenerateBoundaries::
            DISCARD_HOLES);

    std::vector<std::unique_ptr<S2Builder::Layer>> layers;
    layers.reserve(3);
    layers.push_back(std::make_unique<s2builderutil::S2PointVectorLayer>(
        &out_points, point_opts));
    layers.push_back(std::make_unique<PolylineAndDegenerateLayer>(
        &out_polylines, &out_points));
    layers.push_back(std::make_unique<s2builderutil::LaxPolygonLayer>(
        &out_lax_poly, poly_opts));

    S2BooleanOperation boolean_op(op_type, std::move(layers), options);
    S2Error error;
    if (!boolean_op.Build(index_a, index_b, &error)) {
      if (status != nullptr) {
        *status = 1;
      }
      return nullptr;
    }

    auto result = std::make_unique<GometrySphericalBooleanResult>();
    result->polygon_offsets.push_back(0);
    result->ring_offsets.push_back(0);

    // Inspect polygon output (handling Full, degenerate shells, single loop
    // fast path, and multi-loop shell/hole hierarchy).
    const int num_loops = out_lax_poly.num_loops();
    if (num_loops == 1 && out_lax_poly.num_loop_vertices(0) == 0) {
      result->is_full = 1;
      result->line_offsets.push_back(0);
      result->points_start = 0;
      if (status != nullptr) {
        *status = 0;
      }
      return result.release();
    }

    std::vector<int> candidate_loops;
    candidate_loops.reserve(static_cast<std::size_t>(num_loops));
    for (int i = 0; i < num_loops; ++i) {
      const int nv = out_lax_poly.num_loop_vertices(i);
      if (nv == 0) {
        // Full loop alongside other loops should not happen after DISCARD_HOLES.
        if (status != nullptr) {
          *status = 1;
        }
        return nullptr;
      } else if (nv == 1) {
        out_points.push_back(out_lax_poly.loop_vertex(i, 0));
      } else if (nv == 2) {
        out_polylines.push_back(
            {out_lax_poly.loop_vertex(i, 0), out_lax_poly.loop_vertex(i, 1)});
      } else {
        candidate_loops.push_back(i);
      }
    }

    std::vector<int> areal_loop_ids;
    areal_loop_ids.reserve(candidate_loops.size());
    if (!partition_areal_and_sibling_loops(out_lax_poly, candidate_loops,
                                           areal_loop_ids, out_polylines)) {
      if (status != nullptr) {
        *status = 1;
      }
      return nullptr;
    }

    if (areal_loop_ids.size() == 1) {
      // Single-shell fast path: no S2Polygon hierarchy needed.
      const int loop_id = areal_loop_ids[0];
      const int nv = out_lax_poly.num_loop_vertices(loop_id);
      result->vertices.reserve(static_cast<std::size_t>(nv) + 1);
      for (int k = 0; k < nv; ++k) {
        result->vertices.push_back(
            encode_vertex(out_lax_poly.loop_vertex(loop_id, k), original_sites));
      }
      result->ring_offsets.push_back(result->vertices.size());
      result->polygon_offsets.push_back(1);
    } else if (areal_loop_ids.size() >= 2) {
      std::vector<std::unique_ptr<S2Loop>> s2_loops;
      s2_loops.reserve(areal_loop_ids.size());
      for (const int loop_id : areal_loop_ids) {
        const int nv = out_lax_poly.num_loop_vertices(loop_id);
        std::vector<S2Point> verts;
        verts.reserve(static_cast<std::size_t>(nv));
        for (int k = 0; k < nv; ++k) {
          verts.push_back(out_lax_poly.loop_vertex(loop_id, k));
        }
        auto loop = std::make_unique<S2Loop>(verts, S2Debug::DISABLE);
        s2_loops.push_back(std::move(loop));
      }
      S2Polygon poly;
      poly.set_s2debug_override(S2Debug::DISABLE);
      poly.InitOriented(std::move(s2_loops));
      if (poly.is_full()) {
        result->is_full = 1;
        result->line_offsets.push_back(0);
        result->points_start = 0;
        if (status != nullptr) {
          *status = 0;
        }
        return result.release();
      }
      const int total_loops = poly.num_loops();
      for (int i = 0; i < total_loops; ++i) {
        const S2Loop *shell = poly.loop(i);
        if (shell->depth() % 2 != 0) {
          continue;
        }
        // Emit shell (S2Loop normalizes shells CCW -> interior on left).
        const int sn = shell->num_vertices();
        for (int k = 0; k < sn; ++k) {
          result->vertices.push_back(
              encode_vertex(shell->vertex(k), original_sites));
        }
        result->ring_offsets.push_back(result->vertices.size());
        // Emit direct hole children (S2Loop stores holes normalized CCW in
        // S2Polygon, so emit in reverse = CW so polygon interior is on left).
        for (int j = i + 1; j < total_loops; ++j) {
          if (poly.GetParent(j) == i) {
            const S2Loop *hole = poly.loop(j);
            const int hn = hole->num_vertices();
            for (int k = hn - 1; k >= 0; --k) {
              result->vertices.push_back(
                  encode_vertex(hole->vertex(k), original_sites));
            }
            result->ring_offsets.push_back(result->vertices.size());
          }
        }
        result->polygon_offsets.push_back(result->ring_offsets.size() - 1);
      }
    }

    // Emit polylines.
    result->line_offsets.push_back(result->vertices.size());
    for (const auto &line : out_polylines) {
      if (line.size() < 2) {
        continue;
      }
      for (const S2Point &pt : line) {
        result->vertices.push_back(encode_vertex(pt, original_sites));
      }
      result->line_offsets.push_back(result->vertices.size());
    }

    // Deduplicate and emit residual points.
    result->points_start = result->vertices.size();
    if (!out_points.empty()) {
      absl::flat_hash_set<RayKey> seen;
      seen.reserve(out_points.size());
      for (const S2Point &pt : out_points) {
        if (seen.insert(ray_key(pt)).second) {
          result->vertices.push_back(encode_vertex(pt, original_sites));
        }
      }
    }

    if (status != nullptr) {
      *status = 0;
    }
    return result.release();
  } catch (const std::bad_alloc &) {
    std::abort();
  } catch (...) {
    if (status != nullptr) {
      *status = 2;
    }
    return nullptr;
  }
}

void gometry_spherical_boolean_result_drop(
    GometrySphericalBooleanResult *result) noexcept {
  delete result;
}

std::uint8_t gometry_spherical_boolean_result_is_full(
    const GometrySphericalBooleanResult *result) noexcept {
  return result != nullptr ? result->is_full : 0;
}

const GometrySphericalDirectVertex *gometry_spherical_boolean_result_vertices(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept {
  if (result == nullptr) {
    *count = 0;
    return nullptr;
  }
  *count = result->vertices.size();
  return result->vertices.data();
}

const std::size_t *gometry_spherical_boolean_result_ring_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept {
  if (result == nullptr) {
    *count = 0;
    return nullptr;
  }
  *count = result->ring_offsets.size();
  return result->ring_offsets.data();
}

const std::size_t *gometry_spherical_boolean_result_polygon_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept {
  if (result == nullptr) {
    *count = 0;
    return nullptr;
  }
  *count = result->polygon_offsets.size();
  return result->polygon_offsets.data();
}

const std::size_t *gometry_spherical_boolean_result_line_offsets(
    const GometrySphericalBooleanResult *result, std::size_t *count) noexcept {
  if (result == nullptr) {
    *count = 0;
    return nullptr;
  }
  *count = result->line_offsets.size();
  return result->line_offsets.data();
}

std::size_t gometry_spherical_boolean_result_points_start(
    const GometrySphericalBooleanResult *result) noexcept {
  return result != nullptr ? result->points_start : 0;
}

} // extern "C"
