#ifndef GOMETRY_PROJ_GRID_H
#define GOMETRY_PROJ_GRID_H

// Private, pinned executor inspection ABI. No object or reader ownership
// crosses this boundary. All callbacks are synchronous and must not throw or
// transform.
#include "gometry_proj_grid_abi.h"
#include "proj.h"
#include <cstddef>
#include <cstdint>

// Shared by the structural walk and actual invocation observations. Existing
// graph phases 0..5 and runtime reader-lookup event 3 retain their meanings.
constexpr int gometry_proj_kernel_output_event = 6;

extern "C" {
typedef int (*GometryProjStageVisitor)(const GometryProjStage *, void *);
typedef int (*GometryProjParameterVisitor)(const char *, void *);
typedef int (*GometryProjGridNodeVisitor)(const GometryProjGridNode *, void *);
typedef int (*GometryProjGridCellVisitor)(const GometryProjGridCell *, void *);
typedef void (*GometryProjStageObserver)(const GometryProjStageSite *, void *);
// Fixed inverse geostationary grid. 1 fills height * width boolean bytes,
// 0 unsupported, -1 internal error. Does not execute a transform.
int gometry_proj_geos_footprint(PJ *, const double *, size_t, const double *,
                                size_t, uint8_t *) noexcept;
int gometry_proj_visit_stages(PJ *, PJ_DIRECTION, GometryProjStageVisitor,
                              void *) noexcept;
int gometry_proj_visit_parameters(const PJ *, GometryProjParameterVisitor,
                                  void *) noexcept;
// Returns 1 complete, 0 visitor stopped, -1 I/O/error, -2 deferred/unopened,
// -3 not a grid owner, -4 resource replacement. Never opens an unused stage.
int gometry_proj_visit_grid(const PJ *, int phase, const double window[4],
                            GometryProjGridNodeVisitor,
                            GometryProjGridCellVisitor, void *) noexcept;
uint64_t gometry_proj_grid_revision(const PJ *) noexcept;
// Pure effective-filter read on the actual adaptive root; zero for fixed maps.
// Comparison is meaningful only within one held operation, not across PJs.
int gometry_proj_selection_policy_receipt(const PJ *) noexcept;
// 1 initializes the full descriptor; 0 unavailable; -1 inspection error.
// No availability discovery, reader opening, warning consumption or execution.
int gometry_proj_dispatcher_fallback(const PJ *,
                                     GometryProjDispatcherFallback *) noexcept;
int gometry_proj_invocation_context(const PJ *,
                                    GometryProjInvocationContext *) noexcept;
int gometry_proj_grid_phase(const PJ *, int, GometryProjGridPhase *) noexcept;
int gometry_proj_kernel(const PJ *, GometryProjKernel *) noexcept;
// Pure scalar mathematics; no context or PJ is used. Mercator and units share
// their actual callback bodies.
// Mercator returns zero on success, or the native scalar domain/iteration
// error.
int gometry_proj_mercator_ordinate(GometryProjMercator, int, double,
                                   double *) noexcept;
double gometry_proj_scalar_unit(GometryProjScalarUnit, int, double) noexcept;
// Copied native wrapper rule; zero on success, otherwise its scalar error.
int gometry_proj_scalar_wrapper(GometryProjScalarWrapper, double,
                                double *) noexcept;
// Kernel-only geometric law: kind 1 is a resolved pure spherical rotation.
// This does not qualify wrappers, candidate choice or numerical execution.
int gometry_proj_surface_kernel(const PJ *,
                                GometryProjSurfaceKernel *) noexcept;
size_t gometry_proj_trans_batch(
    PJ *, PJ_DIRECTION, size_t, double *, double *, double *, double *, size_t,
    uint8_t *, int *, int *, GometryProjStageObserver, void *) noexcept;
}

// Native-only helpers; definitions live beside their actual opaque owners.
bool gometry_proj_walk_stage(PJ *, PJ_DIRECTION, int, int, const double *,
                             GometryProjStageVisitor, void *);
bool gometry_proj_walk_pipeline(PJ *, PJ_DIRECTION, int, int, const double *,
                                GometryProjStageVisitor, void *);
bool gometry_proj_walk_omitted(PJ *, PJ_DIRECTION, int, int, const double *,
                               GometryProjStageVisitor, void *);
int gometry_proj_gridshift_visit(PJ *, int, const double *,
                                 GometryProjGridNodeVisitor,
                                 GometryProjGridCellVisitor, void *);
int gometry_proj_hgridshift_visit(PJ *, int, const double *,
                                  GometryProjGridNodeVisitor,
                                  GometryProjGridCellVisitor, void *);
int gometry_proj_vgridshift_visit(PJ *, int, const double *,
                                  GometryProjGridNodeVisitor,
                                  GometryProjGridCellVisitor, void *);
int gometry_proj_xyzgridshift_visit(PJ *, int, const double *,
                                    GometryProjGridNodeVisitor,
                                    GometryProjGridCellVisitor, void *);
int gometry_proj_deformation_visit(PJ *, int, const double *,
                                   GometryProjGridNodeVisitor,
                                   GometryProjGridCellVisitor, void *);
void gometry_proj_observe_stage(PJ *, const PJ_COORD &, PJ_DIRECTION,
                                int) noexcept;
void gometry_proj_observe_lookup(PJ_CONTEXT *, double, double, int,
                                 int) noexcept;
PJ *gometry_proj_xyzgridshift_lookup(PJ *) noexcept;
PJ *gometry_proj_deformation_lookup(PJ *) noexcept;
void gometry_proj_hgrid_inverse_rule(int &, double &) noexcept;
int gometry_proj_gridshift_phase(PJ *, int, GometryProjGridPhase &);
int gometry_proj_hgridshift_phase(PJ *, int, GometryProjGridPhase &);
int gometry_proj_vgridshift_phase(PJ *, int, GometryProjGridPhase &);
int gometry_proj_xyzgridshift_phase(PJ *, int, GometryProjGridPhase &);
int gometry_proj_deformation_phase(PJ *, int, GometryProjGridPhase &);
void gometry_proj_affine_kernel(PJ *, GometryProjAffine &);
void gometry_proj_axis_kernel(PJ *, GometryProjAxis &);
void gometry_proj_units_kernel(PJ *, GometryProjUnits &);
// Active native X/Y/Z/T lanes overwrite with the same values in both directions.
bool gometry_proj_coordinate_set_kernel(const PJ *, GometryProjCoordinateSet &);
void gometry_proj_helmert_kernel(PJ *, GometryProjHelmert &);
bool gometry_proj_lcc_kernel(const PJ *, double *);
bool gometry_proj_polar_kernel(const PJ *, double *);
bool gometry_proj_mollweide_kernel(const PJ *, GometryProjMollweide &);
bool gometry_proj_azimuthal_kernel(const PJ *, GometryProjAzimuthal &);
bool gometry_proj_cylindrical_kernel(const PJ *, GometryProjCylindrical &);
bool gometry_proj_orthographic_kernel(const PJ *, GometryProjOrthographic &);
bool gometry_proj_sterea_kernel(const PJ *, GometryProjSterea &);
bool gometry_proj_mercator_kernel(const PJ *, GometryProjMercator &);
double gometry_proj_sinhpsi2tanphi(double, double, int *) noexcept;
bool gometry_proj_gauss_kernel(const void *, GometryProjSterea &);
bool gometry_proj_trig_pseudocylindrical_kernel(
    const PJ *, GometryProjTrigPseudocylindrical &);
double gometry_proj_asin_limit();
bool gometry_proj_sinusoidal_kernel(const PJ *, GometryProjSinusoidal &);
bool gometry_proj_urmaev_kernel(const PJ *, GometryProjSinusoidal &);
bool gometry_proj_wagner_sine_kernel(const PJ *, GometryProjSinusoidal &);
bool gometry_proj_pseudocylindrical_kernel(const PJ *,
                                           GometryProjPseudocylindrical &);
bool gometry_proj_eckert_one_kernel(const PJ *, GometryProjPseudocylindrical &);
bool gometry_proj_eckert_five_kernel(const PJ *,
                                     GometryProjPseudocylindrical &);
bool gometry_proj_putnins_three_kernel(const PJ *,
                                       GometryProjPseudocylindrical &);
bool gometry_proj_putnins_five_kernel(const PJ *,
                                      GometryProjPseudocylindrical &);
bool gometry_proj_winkel_one_kernel(const PJ *, GometryProjPseudocylindrical &);
bool gometry_proj_meridional_latitude(const double *, GometryProjLatitude &);
bool gometry_proj_meridional_cone_kernel(const PJ *,
                                         GometryProjMeridionalCone &);
bool gometry_proj_simple_conic_kernel(const PJ *, GometryProjMeridionalCone &);
bool gometry_proj_authalic_bracketed_latitude(const PJ *, double,
                                              GometryProjLatitude &);
bool gometry_proj_central_cylindrical_kernel(const PJ *,
                                             GometryProjCylindrical &);
bool gometry_proj_miller_cylindrical_kernel(const PJ *,
                                            GometryProjCylindrical &);
bool gometry_proj_gall_cylindrical_kernel(const PJ *, GometryProjCylindrical &);
bool gometry_proj_equal_area_cylindrical_kernel(const PJ *,
                                                GometryProjCylindrical &);
bool gometry_proj_equal_area_cone_kernel(const PJ *,
                                         GometryProjEqualAreaCone &);
bool gometry_proj_authalic_latitude(const PJ *, const double *, double, bool,
                                    GometryProjLatitude &);
bool gometry_proj_identity_angular_kernel(const PJ *) noexcept;
bool gometry_proj_spherical_rotation_kernel(const PJ *) noexcept;

// Completion is emitted on ordinary returns, including native errors.
class GometryProjStageScope {
    PJ *stage;
    PJ_COORD &coordinate;
    PJ_DIRECTION direction;
    bool observed;

  public:
    GometryProjStageScope(PJ *p, PJ_COORD &c, PJ_DIRECTION d, bool active)
        : stage(p), coordinate(c), direction(d), observed(active) {
        if (observed)
            gometry_proj_observe_stage(stage, coordinate, direction, 0);
    }
    ~GometryProjStageScope() {
        if (observed)
            gometry_proj_observe_stage(stage, coordinate, direction, 2);
    }
};

#endif
