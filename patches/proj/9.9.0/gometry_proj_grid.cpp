// Request-scoped inspection of the actual operation graph. This file never
// creates an operation, selects an adaptive candidate, or opens a grid.
#define FROM_PROJ_CPP
#include "gometry_proj_grid.h"
#include "proj/coordinateoperation.hpp"
#include "proj_internal.h"
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>

// Resolved private callbacks and state are checked by their actual owners.
// Merely naming ob_tran or requesting an o_proj parameter is not a surface law.
extern "C" int
gometry_proj_surface_kernel(const PJ *p,
                            GometryProjSurfaceKernel *out) noexcept {
    if (!p || !out)
        return -1;
    *out = {};
    if (p->short_name && !std::strcmp(p->short_name, "ob_tran") &&
        gometry_proj_spherical_rotation_kernel(p))
        out->kind = 1;
    return 1;
}

namespace {
namespace wrapper = scalar_wrapper_kind;

// Scalar rules exclude separately visited auxiliary kernels. The native
// wrapper switches supply these effects; a unit-domain label alone is not
// identity evidence. Rust copies only the coefficients used by each rule.
int prepare_wrapper(const PJ *p, bool forward) {
    if (forward) {
        if (p->skip_fwd_prepare)
            return wrapper::IDENTITY;
        // Angular preparation also clamps latitude and shifts longitude.
        if (p->left == PJ_IO_UNITS_RADIANS)
            return wrapper::UNPROVIDED;
        return wrapper::FORWARD_GUARD;
    }
    if (p->skip_inv_prepare)
        return wrapper::IDENTITY;
    switch (p->right) {
    case PJ_IO_UNITS_WHATEVER:
    case PJ_IO_UNITS_DEGREES:
    case PJ_IO_UNITS_RADIANS:
        return wrapper::INVERSE_GUARD;
    case PJ_IO_UNITS_PROJECTED:
        return wrapper::PREPARE_PROJECTED;
    case PJ_IO_UNITS_CLASSIC:
        return wrapper::PREPARE_CLASSIC;
    default:
        return wrapper::UNPROVIDED;
    }
}

int finalize_wrapper(const PJ *p, bool forward, int axis) {
    if (forward) {
        if (p->skip_fwd_finalize)
            return wrapper::IDENTITY;
        switch (p->right) {
        case PJ_IO_UNITS_WHATEVER:
        case PJ_IO_UNITS_DEGREES:
            return wrapper::IDENTITY;
        case PJ_IO_UNITS_RADIANS:
            return axis == 0 && p->is_long_wrap_set ? wrapper::UNPROVIDED
                                                    : wrapper::IDENTITY;
        case PJ_IO_UNITS_PROJECTED:
            return wrapper::FINALIZE_PROJECTED;
        case PJ_IO_UNITS_CLASSIC:
            return wrapper::FINALIZE_CLASSIC;
        default:
            return wrapper::UNPROVIDED;
        }
    }
    if (p->skip_inv_finalize)
        return wrapper::IDENTITY;
    if (p->left == PJ_IO_UNITS_RADIANS)
        return axis == 0 || p->geoc ? wrapper::UNPROVIDED : wrapper::IDENTITY;
    return axis == 0 ? wrapper::INVERSE_GUARD : wrapper::IDENTITY;
}

bool paired_scalar_auxiliaries(const PJ *p) {
    const bool angular_auxiliary =
        p->left == PJ_IO_UNITS_RADIANS &&
        (!p->skip_fwd_prepare || !p->skip_inv_finalize) &&
        (p->hgridshift || p->vgridshift || p->helmert ||
         (p->cart_wgs84 && p->cart));
    const bool cartesian_auxiliary =
        (p->left == PJ_IO_UNITS_CARTESIAN && !p->skip_fwd_prepare &&
         p->helmert) ||
        (p->right == PJ_IO_UNITS_CARTESIAN && p->is_geocent &&
         (!p->skip_fwd_finalize || !p->skip_inv_prepare));
    if (angular_auxiliary || cartesian_auxiliary)
        return false;
    if (p->axisswap &&
        (p->skip_fwd_finalize != 0) != (p->skip_inv_prepare != 0)) {
        // A one-sided auxiliary may still change only Z/T. Otherwise reversing
        // the observed axis step would invent an absent opposite wrapper.
        GometryProjAxis axis{};
        gometry_proj_axis_kernel(p->axisswap, axis);
        return axis.order[0] == 0 && axis.order[1] == 1 && axis.sign[0] == 1 &&
               axis.sign[1] == 1;
    }
    return true;
}

int family(const PJ *p) {
    if (!p->alternativeCoordinateOperations.empty())
        return 9;
    const char *name = p->short_name ? p->short_name : "";
    if (!std::strcmp(name, "pipeline"))
        return 1;
    if (p->right == PJ_IO_UNITS_CLASSIC)
        return 2;
    if (!std::strcmp(name, "affine") || !std::strcmp(name, "geogoffset") ||
        !std::strcmp(name, "unitconvert") || !std::strcmp(name, "axisswap"))
        return 3;
    if (!std::strcmp(name, "cart") || !std::strcmp(name, "helmert") ||
        !std::strcmp(name, "molobadekas") || !std::strcmp(name, "molodensky"))
        return 4;
    if (!std::strcmp(name, "push") || !std::strcmp(name, "pop"))
        return 5;
    if (!std::strcmp(name, "gridshift") || !std::strcmp(name, "hgridshift") ||
        !std::strcmp(name, "vgridshift") ||
        !std::strcmp(name, "xyzgridshift") || !std::strcmp(name, "deformation"))
        return 6;
    if (!std::strcmp(name, "set") || !std::strcmp(name, "t_epoch"))
        return 7;
    if (!std::strcmp(name, "noop") || !std::strcmp(name, "longlat") ||
        !std::strcmp(name, "latlong"))
        return 8;
    return 0;
}

bool emit(PJ *p, PJ_DIRECTION direction, int candidate, int depth, int event,
          const double *bounds, GometryProjStageVisitor visitor, void *data) {
    GometryProjStage stage{};
    stage.stage = p;
    stage.method = p->short_name;
    stage.candidate = candidate;
    stage.depth = depth;
    stage.event = event;
    stage.direction = static_cast<int>(direction);
    stage.input_units = direction == PJ_FWD ? p->left : p->right;
    stage.output_units = direction == PJ_FWD ? p->right : p->left;
    stage.family = family(p);
    // pj_obj_create can retain an ISO operation after executable construction
    // fails. Neither an unknown family nor an availability cache proves this.
    stage.has_directional_kernel = direction == PJ_FWD
                                       ? (p->fwd4d || p->fwd3d || p->fwd)
                                       : (p->inv4d || p->inv3d || p->inv);
    stage.frame.semi_major = p->a;
    stage.frame.inverse_semi_major = p->ra;
    stage.frame.eccentricity_squared = p->es;
    stage.frame.flattening = p->f;
    stage.frame.central_meridian = p->lam0;
    stage.frame.latitude_origin = p->phi0;
    stage.frame.prime_meridian = p->from_greenwich;
    stage.frame.false_x = p->x0;
    stage.frame.false_y = p->y0;
    stage.frame.false_z = p->z0;
    stage.frame.scale = p->k0;
    stage.frame.to_metre = p->to_meter;
    stage.frame.from_metre = p->fr_meter;
    stage.frame.vertical_to_metre = p->vto_meter;
    stage.frame.vertical_from_metre = p->vfr_meter;
    stage.frame.identity_phase[0] = p->gometryIdentityPhaseHigh;
    stage.frame.identity_phase[1] = p->gometryIdentityPhaseLow;
    stage.frame.has_identity_phase = p->gometryIdentityPhase;
    // Each numerical direction keeps its own wrapper rule. In particular,
    // PROJECTED finalization adds the origin and scales, without CLASSIC's
    // multiplication by a; even a zero origin is an actual floating operation.
    stage.frame.scalar_auxiliaries_complete = paired_scalar_auxiliaries(p);
    for (int axis = 0; axis != 2; ++axis) {
        stage.frame.scalar_wrapper_kinds[axis] = prepare_wrapper(p, true);
        stage.frame.scalar_wrapper_kinds[2 + axis] =
            finalize_wrapper(p, true, axis);
        stage.frame.scalar_wrapper_kinds[4 + axis] = prepare_wrapper(p, false);
        stage.frame.scalar_wrapper_kinds[6 + axis] =
            finalize_wrapper(p, false, axis);
    }
    if (bounds)
        std::copy(bounds, bounds + 8, stage.candidate_bounds);
    stage.candidate_flags = bounds ? static_cast<int>(bounds[8]) : 0;
    stage.flags =
        (p->over ? 1 : 0) | (p->geoc ? 2 : 0) | (bounds ? 32 : 0) |
        (p->is_geocent ? 4 : 0) |
        ((direction == PJ_FWD ? p->skip_fwd_prepare : p->skip_inv_prepare)
             ? 8
             : 0) |
        ((direction == PJ_FWD ? p->skip_fwd_finalize : p->skip_inv_finalize)
             ? 16
             : 0);
    return !visitor || visitor(&stage, data);
}
} // namespace

extern "C" int gometry_proj_scalar_wrapper(GometryProjScalarWrapper rule,
                                           double value, double *out) noexcept {
    if (!out)
        return PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE;
    if (rule.kind == wrapper::FORWARD_GUARD && value == HUGE_VAL)
        return PROJ_ERR_COORD_TRANSFM_INVALID_COORD;
    if ((rule.kind == wrapper::INVERSE_GUARD ||
         rule.kind == wrapper::PREPARE_PROJECTED ||
         rule.kind == wrapper::PREPARE_CLASSIC) &&
        value == HUGE_VAL)
        return PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN;
    switch (rule.kind) {
    case wrapper::IDENTITY:
    case wrapper::FORWARD_GUARD:
    case wrapper::INVERSE_GUARD:
        *out = value;
        break;
    case wrapper::FINALIZE_CLASSIC:
        value *= rule.first_scale;
        PROJ_FALLTHROUGH;
    case wrapper::FINALIZE_PROJECTED:
        *out = rule.last_scale * (value + rule.offset);
        break;
    case wrapper::PREPARE_CLASSIC:
    case wrapper::PREPARE_PROJECTED:
        value = rule.first_scale * value - rule.offset;
        if (rule.kind == wrapper::PREPARE_CLASSIC)
            value *= rule.last_scale;
        *out = value;
        break;
    default:
        return PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE;
    }
    return 0;
}

bool gometry_proj_walk_omitted(PJ *p, PJ_DIRECTION direction, int candidate,
                               int depth, const double *bounds,
                               GometryProjStageVisitor visitor, void *data) {
    return emit(p, direction, candidate, depth, 3, bounds, visitor, data);
}

bool gometry_proj_walk_stage(PJ *p, PJ_DIRECTION direction, int candidate,
                             int depth, const double *bounds,
                             GometryProjStageVisitor visitor, void *data) {
    if (!emit(p, direction, candidate, depth, 0, bounds, visitor, data))
        return false;
    const auto child = [&](PJ *operation, PJ_DIRECTION dir) {
        return !operation ||
               gometry_proj_walk_stage(
                   operation,
                   operation->inverted ? pj_opposite_direction(dir) : dir,
                   candidate, depth + 1, bounds, visitor, data);
    };
    if (direction == PJ_INV && !p->skip_inv_prepare &&
        !child(p->axisswap, PJ_INV))
        return false;
    if (direction == PJ_INV && !p->skip_inv_prepare &&
        p->right == PJ_IO_UNITS_CARTESIAN && p->is_geocent &&
        !child(p->cart, PJ_INV))
        return false;
    if (direction == PJ_FWD && !p->skip_fwd_prepare) {
        if (p->left == PJ_IO_UNITS_RADIANS) {
            if (p->hgridshift) {
                if (!child(p->hgridshift, PJ_INV))
                    return false;
            } else if (p->helmert || (p->cart_wgs84 && p->cart)) {
                if (!child(p->cart_wgs84, PJ_FWD) ||
                    !child(p->helmert, PJ_INV) || !child(p->cart, PJ_INV))
                    return false;
            }
            if (!child(p->vgridshift, PJ_FWD))
                return false;
        } else if (p->left == PJ_IO_UNITS_CARTESIAN && p->helmert &&
                   !child(p->helmert, PJ_INV))
            return false;
    }
    if (!emit(p, direction, candidate, depth, 1, bounds, visitor, data))
        return false;
    PJ *lookup = nullptr;
    if (p->short_name && !std::strcmp(p->short_name, "xyzgridshift"))
        lookup = gometry_proj_xyzgridshift_lookup(p);
    if (p->short_name && !std::strcmp(p->short_name, "deformation"))
        lookup = gometry_proj_deformation_lookup(p);
    if (lookup) {
        if (!emit(p, direction, candidate, depth, 4, bounds, visitor, data) ||
            !child(lookup, PJ_INV) ||
            !emit(p, direction, candidate, depth, 5, bounds, visitor, data))
            return false;
    }
    if (family(p) == 1 &&
        !gometry_proj_walk_pipeline(p, direction, candidate, depth + 1, bounds,
                                    visitor, data))
        return false;
    if (!emit(p, direction, candidate, depth, gometry_proj_kernel_output_event,
              bounds, visitor, data))
        return false;
    if (direction == PJ_INV && !p->skip_inv_finalize &&
        p->left == PJ_IO_UNITS_RADIANS) {
        if (!child(p->vgridshift, PJ_INV))
            return false;
        if (p->hgridshift) {
            if (!child(p->hgridshift, PJ_FWD))
                return false;
        } else if (p->helmert || (p->cart_wgs84 && p->cart)) {
            if (!child(p->cart, PJ_FWD) || !child(p->helmert, PJ_FWD) ||
                !child(p->cart_wgs84, PJ_INV))
                return false;
        }
    }
    if (direction == PJ_FWD && !p->skip_fwd_finalize) {
        if (p->right == PJ_IO_UNITS_CARTESIAN && p->is_geocent &&
            !child(p->cart, PJ_FWD))
            return false;
        if (!child(p->axisswap, PJ_FWD))
            return false;
    }
    return emit(p, direction, candidate, depth, 2, bounds, visitor, data);
}

extern "C" int gometry_proj_visit_stages(PJ *operation, PJ_DIRECTION direction,
                                         GometryProjStageVisitor visitor,
                                         void *data) noexcept {
    try {
        if (!operation)
            return -1;
        if (operation->inverted)
            direction = pj_opposite_direction(direction);
        if (operation->alternativeCoordinateOperations.empty())
            return gometry_proj_walk_stage(operation, direction, -1, 0, nullptr,
                                           visitor, data)
                       ? 1
                       : 0;
        if (!emit(operation, direction, -1, 0, 0, nullptr, visitor, data) ||
            !emit(operation, direction, -1, 0, 1, nullptr, visitor, data))
            return 0;
        int ordinal = 0;
        for (const auto &candidate :
             operation->alternativeCoordinateOperations) {
            // Inspect only the held candidate's native cache. Calling
            // isInstantiable() here would perform availability discovery.
            const int instantiability =
                candidate.gometry_cached_instantiability();
            const double bounds[]{
                candidate.minxSrc,
                candidate.minySrc,
                candidate.maxxSrc,
                candidate.maxySrc,
                candidate.minxDst,
                candidate.minyDst,
                candidate.maxxDst,
                candidate.maxyDst,
                static_cast<double>(
                    (candidate.srcIsLonLatDegree ? 1 : 0) |
                    (candidate.srcIsLatLonDegree ? 2 : 0) |
                    (candidate.dstIsLonLatDegree ? 4 : 0) |
                    (candidate.dstIsLatLonDegree ? 8 : 0) |
                    (candidate.pjSrcGeocentricToLonLat ? 16 : 0) |
                    (candidate.pjDstGeocentricToLonLat ? 32 : 0) |
                    (instantiability != -1 ? 64 : 0) |
                    (instantiability == 1 ? 128 : 0))};
            if (!gometry_proj_walk_stage(candidate.pj, direction, ordinal++, 1,
                                         bounds, visitor, data))
                return 0;
        }
        return emit(operation, direction, -1, 0, 2, nullptr, visitor, data) ? 1
                                                                            : 0;
    } catch (...) {
        return -1;
    }
}

extern "C" int gometry_proj_visit_parameters(
    const PJ *stage, GometryProjParameterVisitor visitor, void *data) noexcept {
    if (!stage || !visitor)
        return -1;
    for (auto parameter = stage->params; parameter; parameter = parameter->next)
        if (!visitor(parameter->param, data))
            return 0;
    return 1;
}

extern "C" uint64_t gometry_proj_grid_revision(const PJ *operation) noexcept {
    return operation ? operation->ctx->gometryGridRevision : 0;
}

extern "C" int
gometry_proj_selection_policy_receipt(const PJ *operation) noexcept {
    // Match proj_trans's initial filter without running availability discovery.
    // Warning consumption can change this regime without replacing a reader.
    return operation && !operation->alternativeCoordinateOperations.empty() &&
           operation->skipNonInstantiable &&
           !operation->warnIfBestTransformationNotAvailable &&
           !operation->errorIfBestTransformationNotAvailable;
}

extern "C" int
gometry_proj_dispatcher_fallback(const PJ *operation,
                                 GometryProjDispatcherFallback *out) noexcept {
    try {
        if (!operation || !out)
            return -1;
        GometryProjDispatcherFallback result{};
        if (operation->alternativeCoordinateOperations.empty()) {
            result.kind = 0; // fixed operation
        } else {
            result.kind = 1; // complete absence of a native fallback
            const auto &alternatives =
                operation->alternativeCoordinateOperations;
            for (size_t index = 0; index < alternatives.size(); ++index) {
                const auto co = dynamic_cast<
                    const NS_PROJ::operation::CoordinateOperation *>(
                    alternatives[index].pj->iso_obj.get());
                // Match proj_trans's predicate, including PROJBasedOperation's
                // own parsing behavior. Empty is not a resource-safety promise.
                // No database means dependency names without availability
                // lookup.
                if (co && co->gridsNeeded(nullptr, true).empty()) {
                    if (index >
                        static_cast<size_t>(std::numeric_limits<int>::max()))
                        return -1;
                    result.kind = 2;
                    result.candidate = static_cast<int>(index);
                    break;
                }
            }
        }
        *out = result;
        return 1;
    } catch (...) {
        return -1;
    }
}

extern "C" int
gometry_proj_invocation_context(const PJ *operation,
                                GometryProjInvocationContext *out) noexcept {
    try {
        if (!operation || !out)
            return -1;
        const auto co =
            dynamic_cast<const NS_PROJ::operation::CoordinateOperation *>(
                operation->iso_obj.get());
        if (!co)
            return 0;
        GometryProjInvocationContext result{};
        result.has_coordinate_epoch = operation->hasCoordinateEpoch;
        if (operation->hasCoordinateEpoch)
            result.coordinate_epoch = operation->coordinateEpoch;
        result.requires_input_time = co->requiresPerCoordinateInputTime();
        *out = result;
        return 1;
    } catch (...) {
        return -1;
    }
}

extern "C" int gometry_proj_kernel(const PJ *stage,
                                   GometryProjKernel *out) noexcept {
    try {
        if (!stage || !out)
            return -1;
        *out = GometryProjKernel{};
        // Adaptive roots are dummy PJ dispatchers. A cloned/normalized root
        // legitimately has no short_name or scalar callback; only its actual
        // candidate children can lend coordinate-kernel coefficients.
        if (!stage->alternativeCoordinateOperations.empty())
            return 0;
        auto p = const_cast<PJ *>(stage);
        if (gometry_proj_mercator_kernel(p, out->mercator)) {
            out->kind = 18;
            return 1;
        }
        if (gometry_proj_eckert_one_kernel(p, out->pseudocylindrical) ||
            gometry_proj_eckert_five_kernel(p, out->pseudocylindrical)) {
            out->kind = 12;
            return 1;
        }
        if (gometry_proj_central_cylindrical_kernel(p, out->cylindrical) ||
            gometry_proj_miller_cylindrical_kernel(p, out->cylindrical) ||
            gometry_proj_gall_cylindrical_kernel(p, out->cylindrical)) {
            out->kind = 9;
            return 1;
        }
        if (gometry_proj_urmaev_kernel(p, out->sinusoidal) ||
            gometry_proj_wagner_sine_kernel(p, out->sinusoidal)) {
            out->kind = 15;
            return 1;
        }
        if (!p->opaque)
            return 0;
        const char *name = p->short_name ? p->short_name : "";
        if (!std::strcmp(name, "affine") || !std::strcmp(name, "geogoffset")) {
            out->kind = 1;
            gometry_proj_affine_kernel(p, out->affine);
        } else if (!std::strcmp(name, "axisswap")) {
            out->kind = 2;
            gometry_proj_axis_kernel(p, out->axis);
        } else if (!std::strcmp(name, "unitconvert")) {
            out->kind = 3;
            gometry_proj_units_kernel(p, out->units);
        } else if (!std::strcmp(name, "set") &&
                   gometry_proj_coordinate_set_kernel(p, out->coordinate_set)) {
            out->kind = 17;
        } else if (!std::strcmp(name, "helmert") ||
                   !std::strcmp(name, "molobadekas")) {
            out->kind = 4;
            gometry_proj_helmert_kernel(p, out->helmert);
        } else if (gometry_proj_lcc_kernel(p, out->radial)) {
            out->kind = 5;
        } else if (gometry_proj_polar_kernel(p, out->radial)) {
            out->kind = 6;
        } else if (gometry_proj_mollweide_kernel(p, out->mollweide)) {
            out->kind = 7;
        } else if (gometry_proj_azimuthal_kernel(p, out->azimuthal)) {
            out->kind = 8;
        } else if (gometry_proj_cylindrical_kernel(p, out->cylindrical) ||
                   gometry_proj_equal_area_cylindrical_kernel(
                       p, out->cylindrical)) {
            out->kind = 9;
        } else if (gometry_proj_equal_area_cone_kernel(p,
                                                       out->equal_area_cone)) {
            out->kind = 10;
        } else if (gometry_proj_meridional_cone_kernel(p,
                                                       out->meridional_cone) ||
                   gometry_proj_simple_conic_kernel(p, out->meridional_cone)) {
            out->kind = 11;
        } else if (gometry_proj_pseudocylindrical_kernel(
                       p, out->pseudocylindrical) ||
                   gometry_proj_putnins_three_kernel(p,
                                                     out->pseudocylindrical) ||
                   gometry_proj_putnins_five_kernel(p,
                                                    out->pseudocylindrical) ||
                   gometry_proj_winkel_one_kernel(p, out->pseudocylindrical)) {
            out->kind = 12;
        } else if (gometry_proj_orthographic_kernel(p, out->orthographic)) {
            out->kind = 13;
        } else if (gometry_proj_trig_pseudocylindrical_kernel(
                       p, out->trig_pseudocylindrical)) {
            out->kind = 14;
        } else if (gometry_proj_sinusoidal_kernel(p, out->sinusoidal)) {
            out->kind = 15;
        } else if (gometry_proj_sterea_kernel(p, out->sterea)) {
            out->kind = 16;
        }
        return 1;
    } catch (...) {
        return -1;
    }
}

extern "C" int gometry_proj_grid_phase(const PJ *stage, int phase,
                                       GometryProjGridPhase *out) noexcept {
    try {
        if (!stage || !out || !stage->short_name)
            return -1;
        *out = GometryProjGridPhase{};
        auto p = const_cast<PJ *>(stage);
        const char *name = stage->short_name;
        if (!std::strcmp(name, "gridshift"))
            return gometry_proj_gridshift_phase(p, phase, *out);
        if (!std::strcmp(name, "hgridshift"))
            return gometry_proj_hgridshift_phase(p, phase, *out);
        if (!std::strcmp(name, "vgridshift"))
            return gometry_proj_vgridshift_phase(p, phase, *out);
        if (!std::strcmp(name, "xyzgridshift"))
            return gometry_proj_xyzgridshift_phase(p, phase, *out);
        if (!std::strcmp(name, "deformation"))
            return gometry_proj_deformation_phase(p, phase, *out);
        return -3;
    } catch (...) {
        return -1;
    }
}

extern "C" int gometry_proj_visit_grid(const PJ *stage, int phase,
                                       const double window[4],
                                       GometryProjGridNodeVisitor node,
                                       GometryProjGridCellVisitor cell,
                                       void *data) noexcept {
    try {
        if (!stage || !window || !stage->short_name)
            return -1;
        for (int i = 0; i < 4; ++i)
            if (!std::isfinite(window[i]))
                return -1;
        if (window[0] > window[2] || window[1] > window[3])
            return -1;
        auto p = const_cast<PJ *>(stage);
        const char *name = stage->short_name;
        if (!std::strcmp(name, "gridshift"))
            return gometry_proj_gridshift_visit(p, phase, window, node, cell,
                                                data);
        if (!std::strcmp(name, "hgridshift"))
            return gometry_proj_hgridshift_visit(p, phase, window, node, cell,
                                                 data);
        if (!std::strcmp(name, "vgridshift"))
            return gometry_proj_vgridshift_visit(p, phase, window, node, cell,
                                                 data);
        if (!std::strcmp(name, "xyzgridshift"))
            return gometry_proj_xyzgridshift_visit(p, phase, window, node, cell,
                                                   data);
        if (!std::strcmp(name, "deformation"))
            return gometry_proj_deformation_visit(p, phase, window, node, cell,
                                                  data);
        return -3;
    } catch (...) {
        return -1;
    }
}
