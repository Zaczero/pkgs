// Synchronous canonical construction, graph-owned buffers and consumer codec.
#pragma once

#include <cstddef>
#include <cstdint>

struct GometrySphericalSite {
  double coordinates[2];
  double ray[3];
};
struct GometrySphericalArc {
  GometrySphericalSite endpoints[2];
};
struct GometrySphericalEdge {
  std::uint32_t endpoints[2];
};
struct GometrySphericalRay {
  double coordinates[3];
};
// Read-only evaluation geometry, never a Site or source-noder input.
struct GometrySphericalWindingProbe {
  GometrySphericalRay vertex;
  GometrySphericalRay departure;
};
struct GometrySphericalRingRange {
  std::size_t fragments[2];
  double reference[3];
  std::int64_t winding;
  int seeded;
};
struct GometrySphericalConstruction;

extern "C" {
// Called synchronously on the constructing thread. Zero initializes one site;
// nonzero stops construction without reading output. No context is retained.
using GometrySphericalPublish = int (*)(void *, const double *,
                                        GometrySphericalSite *);

GometrySphericalConstruction *
gometry_spherical_construct(const GometrySphericalArc *, std::size_t,
                            const GometrySphericalRingRange *, std::size_t,
                            const GometrySphericalWindingProbe *, std::size_t,
                            GometrySphericalPublish, void *) noexcept;
void gometry_spherical_construction_drop(
    GometrySphericalConstruction *) noexcept;
const char *
gometry_spherical_construction_error(const GometrySphericalConstruction *,
                                     std::size_t *) noexcept;
const GometrySphericalSite *
gometry_spherical_construction_sites(const GometrySphericalConstruction *,
                                     std::size_t *) noexcept;
const GometrySphericalRay *
gometry_spherical_construction_rays(const GometrySphericalConstruction *,
                                    std::size_t *) noexcept;
const GometrySphericalEdge *
gometry_spherical_construction_edges(const GometrySphericalConstruction *,
                                     std::size_t *) noexcept;
const std::size_t *
gometry_spherical_construction_offsets(const GometrySphericalConstruction *,
                                       std::size_t *) noexcept;
const std::uint32_t *
gometry_spherical_construction_sources(const GometrySphericalConstruction *,
                                       std::size_t *) noexcept;
const GometrySphericalEdge *gometry_spherical_construction_input_endpoints(
    const GometrySphericalConstruction *, std::size_t *) noexcept;
const GometrySphericalRay *gometry_spherical_construction_reference(
    const GometrySphericalConstruction *) noexcept;
const std::int64_t *
gometry_spherical_construction_windings(const GometrySphericalConstruction *,
                                        std::size_t *) noexcept;
const std::int64_t *gometry_spherical_construction_probe_windings(
    const GometrySphericalConstruction *, std::size_t *) noexcept;
const std::uint8_t *gometry_spherical_construction_ring_validity(
    const GometrySphericalConstruction *, std::size_t *) noexcept;
}
