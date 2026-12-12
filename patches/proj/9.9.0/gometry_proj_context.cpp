#define FROM_PROJ_CPP

#include <cmath>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "filemanager.hpp"
#include "gometry_proj_grid.h"
#include "grids.hpp"
#include "proj/coordinateoperation.hpp"
#include "proj/crs.hpp"
#include "proj_internal.h"

#if PROJ_VERSION_MAJOR != 9 || PROJ_VERSION_MINOR != 9 ||                      \
    PROJ_VERSION_PATCH != 0
#error "gometry_proj_context.cpp requires bundled PROJ 9.9.0"
#endif

namespace {
// PROJ uses ordinal zero on fixed operations for its last-used-operation API.
// That dummy does not name an alternative in an execution observation.
int candidate_ordinal(const PJ &operation) {
    return operation.alternativeCoordinateOperations.empty()
               ? -1
               : operation.iCurCoordOp;
}

// Contexts and their PJ products are thread-bound. The observer borrows one
// synchronous call's callback state; restoring the previous pointer also
// contains native exceptions without leaving a dangling registration.
struct ProjectionObservation {
    PJ_CONTEXT *context;
    PJ *operation;
    GometryProjStageObserver stages;
    void *user_data;
    void *previous;
    std::vector<std::pair<PJ *, PJ_DIRECTION>> active_stages;

    ProjectionObservation(PJ *operationIn, void *userDataIn,
                          GometryProjStageObserver stagesIn)
        : context(operationIn->ctx), operation(operationIn),
          stages(stagesIn), user_data(userDataIn),
          previous(context->gometryMapObserver) {
        context->gometryMapObserver = this;
    }

    ~ProjectionObservation() { context->gometryMapObserver = previous; }

    int selected_candidate() const { return candidate_ordinal(*operation); }
};
} // namespace

void gometry_proj_observe_stage(PJ *stage, const PJ_COORD &coordinate,
                                PJ_DIRECTION direction, int event) noexcept {
    auto *observation =
        static_cast<ProjectionObservation *>(stage->ctx->gometryMapObserver);
    if (!observation || !observation->stages)
        return;
    if (event == 0)
        observation->active_stages.emplace_back(stage, direction);
    const GometryProjStageSite site{stage,
                                    stage->short_name,
                                    coordinate,
                                    static_cast<int>(direction),
                                    event,
                                    proj_errno(stage),
                                    observation->selected_candidate(),
                                    0,
                                    0,
                                    15};
    observation->stages(&site, observation->user_data);
    if (event == 2 && !observation->active_stages.empty())
        observation->active_stages.pop_back();
}

void gometry_proj_observe_lookup(PJ_CONTEXT *ctx, double x, double y, int phase,
                                 int iteration) noexcept {
    const auto *observation =
        static_cast<const ProjectionObservation *>(ctx->gometryMapObserver);
    if (!observation || !observation->stages ||
        observation->active_stages.empty())
        return;
    const auto &active = observation->active_stages.back();
    const auto stage = active.first;
    const GometryProjStageSite site{stage,
                                    stage->short_name,
                                    proj_coord(x, y, 0, 0),
                                    static_cast<int>(active.second),
                                    3,
                                    proj_errno(stage),
                                    observation->selected_candidate(),
                                    phase,
                                    iteration,
                                    3};
    observation->stages(&site, observation->user_data);
}

// proj_trans_generic exposes a batch errno, not the errno of the first
// nonfinite coordinate. Inspect each result before another call can overwrite
// its reason. A non-null validity lane opts into masking domain misses only.
extern "C" size_t gometry_proj_trans_batch(
    PJ *operation, PJ_DIRECTION direction, size_t count, double *x, double *y,
    double *z, double *t, size_t nt, uint8_t *valid, int *error,
    int *selected_candidate, GometryProjStageObserver stages,
    void *user_data) noexcept {
    *selected_candidate = -1;
    *error = 0;
    try {
        // proj_trans owns direction inversion. Only the time lane broadcasts.
        const auto run = [&]() {
            for (size_t i = 0; i < count; ++i) {
                const double time = t ? t[nt == 1 ? 0 : i] : HUGE_VAL;
                const auto input = proj_coord(x[i], y[i], z ? z[i] : 0, time);
                operation->gometryMissingGrid = false;
                proj_errno_reset(operation);
                const auto result = proj_trans(operation, direction, input);
                const auto &v = result.xyzt;
                // A successful fallback can retain an earlier candidate's
                // error. Check only returned lanes, then read this point's errno.
                const bool failed_xy = !std::isfinite(v.x) || !std::isfinite(v.y);
                if (failed_xy || (z && !std::isfinite(v.z)) ||
                    (t && !std::isfinite(v.t))) {
                    const int code = proj_errno(operation);
                    if (!valid || !failed_xy ||
                        code != PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN) {
                        *error = code == PROJ_ERR_COORD_TRANSFM_NO_OPERATION &&
                                         operation->gometryMissingGrid
                                     ? -PROJ_ERR_COORD_TRANSFM_NO_OPERATION
                                     : code;
                        return i;
                    }
                    valid[i] = 0;
                    const double nan = std::numeric_limits<double>::quiet_NaN();
                    x[i] = y[i] = nan;
                    if (z)
                        z[i] = nan;
                    if (t && nt == count)
                        t[i] = nan;
                    continue;
                }
                if (valid)
                    valid[i] = 1;
                x[i] = v.x;
                y[i] = v.y;
                if (z)
                    z[i] = v.z;
                if (t && (nt != 1 || i + 1 == count))
                    t[nt == 1 ? 0 : i] = v.t;
            }
            return count;
        };
        if (!stages)
            return run();
        ProjectionObservation observation(operation, user_data, stages);
        const auto processed = run();
        *selected_candidate = observation.selected_candidate();
        return processed;
    } catch (...) {
        *error = PROJ_ERR_OTHER;
        return SIZE_MAX;
    }
}

extern "C" PJ_CONTEXT *gometry_proj_context_create() noexcept;
extern "C" void gometry_proj_clear_database_cache() noexcept;
extern "C" int
gometry_proj_context_enable_default_angular_units(PJ_CONTEXT *context) noexcept;
extern "C" int gometry_proj_grid_is_readable(PJ_CONTEXT *context,
                                             const char *name) noexcept;
extern "C" int gometry_proj_selected_point_motion(const PJ *operation,
                                                  double source_epoch,
                                                  double target_epoch,
                                                  int inverse) noexcept;
extern "C" int gometry_proj_operation_point_motion(const PJ *operation,
                                                   double source_epoch,
                                                   double target_epoch,
                                                   int inverse) noexcept;
extern "C" double
gometry_proj_conventional_period(double radians_per_unit) noexcept;

extern "C" PJ_CONTEXT *gometry_proj_context_create() noexcept {
    try {
        auto context = std::make_unique<pj_ctx>();
        context->iniFileLoaded = true;
        context->endpoint = "https://cdn.proj.org";
        NS_PROJ::FileManager::fillDefaultNetworkInterface(context.get());
        return context.release();
    } catch (...) {
        return nullptr;
    }
}

extern "C" void gometry_proj_clear_database_cache() noexcept {
    pj_clear_sqlite_cache();
}

extern "C" int gometry_proj_context_enable_default_angular_units(
    PJ_CONTEXT *context) noexcept {
    if (context == nullptr) {
        return 0;
    }
    context->gometryDefaultAngularUnits = true;
    return 1;
}

// Open actual grid headers on the caller's resource context. Generic GeoTIFF
// metadata includes velocity/XYZ channels; the legacy readers additionally own
// NTv1/NTv2/CTable2 and GTX. None of these opens selects or executes a map.
extern "C" int gometry_proj_grid_is_readable(PJ_CONTEXT *context,
                                             const char *name) noexcept {
    if (context == nullptr || name == nullptr) {
        if (context != nullptr)
            proj_context_errno_set(context, PROJ_ERR_OTHER_API_MISUSE);
        return -1;
    }
    try {
        const int previous_error = proj_context_errno(context);
        const std::string filename(name);
        const auto readable = [&]() {
            proj_context_errno_set(context, 0);
            if (auto grid =
                    NS_PROJ::GenericShiftGridSet::open(context, filename))
                return !grid->grids().empty();
            proj_context_errno_set(context, 0);
            if (auto grid =
                    NS_PROJ::HorizontalShiftGridSet::open(context, filename))
                return !grid->grids().empty();
            proj_context_errno_set(context, 0);
            if (auto grid =
                    NS_PROJ::VerticalShiftGridSet::open(context, filename))
                return !grid->grids().empty();
            return false;
        }();
        // Header absence/invalidity is the returned availability, not a new
        // coordinate error on the borrowed context.
        proj_context_errno_set(context, previous_error);
        return readable ? 1 : 0;
    } catch (...) {
        proj_context_errno_set(context, PROJ_ERR_OTHER);
        return -1;
    }
}

namespace {
struct GometryMotionEpoch {
    double epoch;
    bool seen;
};

bool advance_point_motion(
    const NS_PROJ::operation::CoordinateOperation *operation,
    GometryMotionEpoch &state, bool inverse) {
    const auto *motion =
        dynamic_cast<const NS_PROJ::operation::PointMotionOperation *>(
            operation);
    if (motion != nullptr) {
        const auto source = motion->sourceCoordinateEpoch();
        const auto target = motion->targetCoordinateEpoch();
        if (!source.has_value() || !target.has_value())
            return false;
        const auto &source_measure = source->coordinateEpoch();
        const auto &target_measure = target->coordinateEpoch();
        if (!(source_measure.unit() == NS_PROJ::common::UnitOfMeasure::YEAR) ||
            !(target_measure.unit() == NS_PROJ::common::UnitOfMeasure::YEAR))
            return false;
        // CoordinateMetadata::create stores the supplied decimal year in YEAR.
        // Converting YEAR through SI and back can change its binary64 value.
        double from = source_measure.value();
        double to = target_measure.value();
        if (inverse)
            std::swap(from, to);
        if (from != state.epoch || !std::isfinite(to))
            return false;
        state.epoch = to;
        state.seen = true;
        return true;
    }
    const auto *concatenated =
        dynamic_cast<const NS_PROJ::operation::ConcatenatedOperation *>(
            operation);
    if (concatenated == nullptr)
        return true;
    const auto &steps = concatenated->operations();
    if (inverse) {
        for (auto step = steps.rbegin(); step != steps.rend(); ++step) {
            if (!advance_point_motion(step->get(), state, true))
                return false;
        }
    } else {
        for (const auto &step : steps) {
            if (!advance_point_motion(step.get(), state, false))
                return false;
        }
    }
    return true;
}
} // namespace

// The same final-execution predicate, applied to one borrowed candidate root.
// Inspection changes neither its selection nor its resource/epoch caches.
extern "C" int gometry_proj_operation_point_motion(const PJ *operation,
                                                   double source_epoch,
                                                   double target_epoch,
                                                   int inverse) noexcept {
    if (operation == nullptr || !std::isfinite(source_epoch) ||
        !std::isfinite(target_epoch))
        return 0;
    try {
        const auto *typed =
            dynamic_cast<const NS_PROJ::operation::CoordinateOperation *>(
                operation->iso_obj.get());
        GometryMotionEpoch state{source_epoch, false};
        return typed != nullptr &&
               advance_point_motion(typed, state, inverse != 0) && state.seen &&
               state.epoch == target_epoch;
    } catch (...) {
        return 0;
    }
}

// Inspect the candidate actually executed by the adaptive PROJ pipeline. A
// candidate's presence in its alternatives is not evidence of its selection.
// The factory constructs ConcatenatedOperation through PROJ's CRS-continuity
// admission; we retain that typed graph and check its motion epoch sequence.
extern "C" int gometry_proj_selected_point_motion(const PJ *operation,
                                                  double source_epoch,
                                                  double target_epoch,
                                                  int inverse) noexcept {
    if (operation == nullptr || operation->iCurCoordOp < 0 ||
        !std::isfinite(source_epoch) || !std::isfinite(target_epoch))
        return 0;
    try {
        const PJ *selected = operation;
        const auto &alternatives = operation->alternativeCoordinateOperations;
        if (!alternatives.empty()) {
            const auto index = static_cast<std::size_t>(operation->iCurCoordOp);
            if (index >= alternatives.size())
                return 0;
            selected = alternatives[index].pj;
        }
        if (selected == nullptr)
            return 0;
        return gometry_proj_operation_point_motion(
            selected, source_epoch, target_epoch, inverse);
    } catch (...) {
        return 0;
    }
}

namespace {
struct GometryDoubleDouble {
    double high;
    double low;
};

GometryDoubleDouble gometry_two_sum(double left, double right) noexcept {
    const double sum = left + right;
    const double right_virtual = sum - left;
    const double error =
        (left - (sum - right_virtual)) + (right - right_virtual);
    return {sum, error};
}

GometryDoubleDouble gometry_add(GometryDoubleDouble left,
                                GometryDoubleDouble right) noexcept {
    const auto leading = gometry_two_sum(left.high, right.high);
    const auto trailing = gometry_two_sum(left.low, right.low);
    const auto middle = gometry_two_sum(leading.low, trailing.high);
    const auto normalized = gometry_two_sum(leading.high, middle.high);
    return gometry_two_sum(normalized.high,
                           normalized.low + middle.low + trailing.low);
}

GometryDoubleDouble gometry_negate(GometryDoubleDouble value) noexcept {
    return {-value.high, -value.low};
}

GometryDoubleDouble gometry_multiply(GometryDoubleDouble left,
                                     GometryDoubleDouble right) noexcept {
    const double product = left.high * right.high;
    const double error = std::fma(left.high, right.high, -product) +
                         left.high * right.low + left.low * right.high;
    const auto normalized = gometry_two_sum(product, error);
    return normalized;
}

GometryDoubleDouble gometry_divide(GometryDoubleDouble numerator,
                                   GometryDoubleDouble denominator) noexcept {
    const double first = numerator.high / denominator.high;
    const auto residual = gometry_add(
        numerator, gometry_negate(gometry_multiply(denominator, {first, 0.0})));
    const double second = (residual.high + residual.low) / denominator.high;
    return gometry_add({first, 0.0}, {second, 0.0});
}

double gometry_round(GometryDoubleDouble value) noexcept {
    return value.high + value.low;
}

GometryDoubleDouble
gometry_selected_pm_degrees(double value, double radians_per_unit) noexcept {
    const double period = gometry_proj_conventional_period(radians_per_unit);
    if (period > 0.0) {
        return gometry_multiply({value, 0.0},
                                gometry_divide({360.0, 0.0}, {period, 0.0}));
    }
    return gometry_multiply(
        gometry_multiply({value, 0.0}, {radians_per_unit, 0.0}),
        gometry_divide({180.0, 0.0}, {M_PI, 0.0}));
}

struct GometryGeographicMetadata {
    double longitude_period = 0.0;
    int longitude_orientation = 0;
    double prime_meridian_value = 0.0;
    double prime_meridian_factor = 0.0;
    bool valid = false;
};

using GometryPj = std::unique_ptr<PJ, decltype(&proj_destroy)>;

bool gometry_read_geographic_metadata(PJ_CONTEXT *context, const PJ *object,
                                      GometryGeographicMetadata &metadata) {
    if (object == nullptr)
        return false;
    const PJ_TYPE type = proj_get_type(object);
    if (type == PJ_TYPE_COORDINATE_METADATA || type == PJ_TYPE_BOUND_CRS) {
        GometryPj base(proj_get_source_crs(context, object), proj_destroy);
        return gometry_read_geographic_metadata(context, base.get(), metadata);
    }
    if (type == PJ_TYPE_COMPOUND_CRS) {
        for (int index = 0;; ++index) {
            GometryPj component(proj_crs_get_sub_crs(context, object, index),
                                proj_destroy);
            if (!component)
                return metadata.valid;
            GometryGeographicMetadata candidate;
            if (gometry_read_geographic_metadata(context, component.get(),
                                                 candidate)) {
                if (metadata.valid)
                    return false;
                metadata = candidate;
            }
        }
    }
    if (type != PJ_TYPE_GEOGRAPHIC_2D_CRS && type != PJ_TYPE_GEOGRAPHIC_3D_CRS)
        return false;

    GometryPj coordinate_system(proj_crs_get_coordinate_system(context, object),
                                proj_destroy);
    if (!coordinate_system)
        return false;
    const int count = proj_cs_get_axis_count(context, coordinate_system.get());
    bool has_longitude = false;
    bool has_latitude = false;
    for (int index = 0; index < count; ++index) {
        const char *direction = nullptr;
        double factor = 0.0;
        if (!proj_cs_get_axis_info(context, coordinate_system.get(), index,
                                   nullptr, nullptr, &direction, &factor,
                                   nullptr, nullptr, nullptr))
            return false;
        if (direction != nullptr && (std::strcmp(direction, "east") == 0 ||
                                     std::strcmp(direction, "west") == 0)) {
            if (has_longitude)
                return false;
            const double period = gometry_proj_conventional_period(factor);
            metadata.longitude_period =
                period > 0.0 ? period : (2.0 * M_PI) / factor;
            metadata.longitude_orientation =
                std::strcmp(direction, "west") == 0 ? -1 : 1;
            has_longitude = true;
        } else if (direction != nullptr &&
                   (std::strcmp(direction, "north") == 0 ||
                    std::strcmp(direction, "south") == 0)) {
            if (has_latitude)
                return false;
            has_latitude = true;
        }
    }
    if (!has_longitude || !has_latitude ||
        !std::isfinite(metadata.longitude_period) ||
        metadata.longitude_period <= 0.0)
        return false;

    GometryPj prime_meridian(proj_get_prime_meridian(context, object),
                             proj_destroy);
    if (!prime_meridian)
        return false;
    if (!proj_prime_meridian_get_parameters(
            context, prime_meridian.get(), &metadata.prime_meridian_value,
            &metadata.prime_meridian_factor, nullptr))
        return false;
    metadata.valid = std::isfinite(metadata.prime_meridian_value) &&
                     std::isfinite(metadata.prime_meridian_factor) &&
                     metadata.prime_meridian_factor > 0.0;
    return metadata.valid;
}
} // namespace

extern "C" double gometry_adjust_longitude_rotation_degrees(
    double offset_degrees, double source_value, double source_factor,
    double target_value, double target_factor, int same_unit) noexcept {
    if (!std::isfinite(offset_degrees) || !std::isfinite(source_value) ||
        !std::isfinite(target_value) || !std::isfinite(source_factor) ||
        !std::isfinite(target_factor) || source_factor <= 0.0 ||
        target_factor <= 0.0)
        return offset_degrees;

    const auto selected_delta =
        gometry_add(gometry_selected_pm_degrees(source_value, source_factor),
                    gometry_negate(gometry_selected_pm_degrees(target_value,
                                                               target_factor)));
    const double declared_offset =
        same_unit != 0
            ? ((source_value - target_value) * source_factor) / (M_PI / 180.0)
            : (source_value * source_factor) / (M_PI / 180.0) -
                  (target_value * target_factor) / (M_PI / 180.0);
    if (offset_degrees == declared_offset)
        return gometry_round(selected_delta);

    const auto residual = gometry_two_sum(offset_degrees, -declared_offset);
    return gometry_round(
        gometry_add(selected_delta, {residual.high, residual.low}));
}

extern "C" void
gometry_proj_configure_default_noop_phase(PJ_CONTEXT *context, PJ *operation,
                                          const PJ *source_crs,
                                          const PJ *target_crs) noexcept {
    if (context == nullptr || operation == nullptr ||
        !context->gometryDefaultAngularUnits ||
        operation->alternativeCoordinateOperations.size() > 1)
        return;
    const PJ *selected =
        operation->alternativeCoordinateOperations.empty()
            ? operation
            : operation->alternativeCoordinateOperations.front().pj;
    if (selected == nullptr || selected->short_name == nullptr ||
        std::strcmp(selected->short_name, "noop") != 0)
        return;

    GometryGeographicMetadata source;
    GometryGeographicMetadata target;
    if (!gometry_read_geographic_metadata(context, source_crs, source) ||
        !gometry_read_geographic_metadata(context, target_crs, target) ||
        source.longitude_period != target.longitude_period ||
        source.longitude_orientation != target.longitude_orientation)
        return;

    const auto selected_source = gometry_selected_pm_degrees(
        source.prime_meridian_value, source.prime_meridian_factor);
    const auto selected_target = gometry_selected_pm_degrees(
        target.prime_meridian_value, target.prime_meridian_factor);
    auto phase_degrees =
        gometry_add(selected_source, gometry_negate(selected_target));
    auto phase_native = gometry_multiply(
        phase_degrees,
        gometry_divide({source.longitude_period, 0.0}, {360.0, 0.0}));
    if (source.longitude_orientation < 0)
        phase_native = gometry_negate(phase_native);
    if (phase_native.high == 0.0 && phase_native.low == 0.0)
        return;

    operation->gometryIdentityPhase = true;
    operation->gometryIdentityPhaseHigh = phase_native.high;
    operation->gometryIdentityPhaseLow = phase_native.low;
}
