// Included in geos.cpp: share the inverse's exact ray test with the grid
// footprint. The last bits of the discriminant decide which limb pixels exist.
#include "gometry_proj_grid.h"
#include <algorithm>
#include <cfenv>
#include <cmath>
#include <cstring>
#include <vector>

// Do not fuse unit scaling with origin subtraction, 1 + t*t in the
// spherical scan, or either product and sum in the ray discriminant.
// A different contraction in the scalar and grid loops can flip a limb bit.
#if defined(__clang__)
#ifndef __wasm__
#pragma float_control(push)
#endif
#pragma clang fp contract(off)
#elif defined(_MSC_VER)
#pragma float_control(push)
#pragma fp_contract(off)
#elif defined(__GNUC__)
#pragma GCC push_options
#pragma GCC optimize("fp-contract=off")
#endif

namespace {
struct Scan {
    double tangent;
    double stretch;
};

static Scan scan(const pj_geos_data &q, double value, bool outer, bool sphere) {
    // Forward angles come from atan. Reject aliases before applying tan.
    if (!(fabs(value) < M_HALFPI * q.radius_g_1))
        return {NAN, NAN};
    const double t = tan(value / q.radius_g_1);
    return {t, outer ? (sphere ? sqrt(1.0 + t * t) : hypot(1.0, t)) : 1.0};
}

struct Ray {
    double vy, vz, a, b, det;
};

static Ray ray(const pj_geos_data &q, Scan x, Scan y) {
    const double vy = x.tangent * y.stretch;
    const double vz = y.tangent * x.stretch;
    const double z = vz / q.radius_p;
    const double a = vy * vy + z * z + 1.0;
    const double b = -2 * q.radius_g;
    return {vy, vz, a, b, b * b - 4 * a * q.C};
}

static PJ_LP geos_inverse(PJ_XY xy, PJ *p) {
    const auto &q = *static_cast<const pj_geos_data *>(p->opaque);
    const bool sphere = p->es == 0.0;
    const Ray r = ray(q, scan(q, xy.x, !q.flip_axis, sphere),
                      scan(q, xy.y, q.flip_axis, sphere));
    if (!(r.det >= 0.)) {
        proj_errno_set(p, PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN);
        return {0., 0.};
    }
    const double k = (-r.b - sqrt(r.det)) / (2 * r.a);
    const double vx = q.radius_g - k;
    const double vy = r.vy * k;
    const double vz = r.vz * k;
    return {atan2(vy, vx), atan(q.radius_p_inv2 * vz / hypot(vx, vy))};
}

// Only the normalized conversion to this CRS's own geographic base. A
// projected unit conversion is a separate stage, before inv_prepare.
struct Disc {
    enum { Start, Scaled, Projected, Complete } phase = Start;
    double scale = 1;
    double x0, y0, ra;
    bool sphere;
    pj_geos_data q;
};

static int inspect_disc(const GometryProjStage *s, void *data) noexcept {
    if (s->event != 1) // kernel entry
        return 1;
    const PJ *p = s->stage;
    if (s->candidate != -1 || !s->method || !s->has_directional_kernel)
        return 0;
    if (s->depth == 0)
        return !std::strcmp(s->method, "pipeline") && s->direction == PJ_FWD &&
               p->skip_fwd_prepare && p->skip_fwd_finalize;
    if (s->depth != 1 || !p->opaque)
        return 0;
    auto &d = *static_cast<Disc *>(data);
    if (p->inv == geos_inverse && s->direction == PJ_INV &&
        (d.phase == Disc::Start || d.phase == Disc::Scaled) && !p->inv3d &&
        !p->inv4d && !p->skip_inv_prepare && p->right == PJ_IO_UNITS_CLASSIC &&
        p->to_meter == 1.0) {
        d.phase = Disc::Projected;
        d.q = *static_cast<const pj_geos_data *>(p->opaque);
        d.sphere = p->es == 0.0;
        d.x0 = p->x0;
        d.y0 = p->y0;
        d.ra = p->ra;
        return std::isfinite(d.x0) && std::isfinite(d.y0) && d.ra > 0 &&
               std::isfinite(d.ra) && d.q.radius_p > 0 && d.q.C > 0 &&
               std::isfinite(d.q.C);
    }
    if (std::strcmp(s->method, "unitconvert") || s->direction != PJ_FWD ||
        !p->skip_fwd_prepare)
        return 0;
    if (d.phase == Disc::Projected && p->left == PJ_IO_UNITS_RADIANS) {
        d.phase = Disc::Complete; // output angular units don't affect the ray
        return 1;
    }
    if (d.phase != Disc::Start || p->right != PJ_IO_UNITS_PROJECTED ||
        (!p->skip_fwd_finalize &&
         (p->x0 != 0.0 || p->y0 != 0.0 || p->fr_meter != 1.0)))
        return 0;
    GometryProjUnits units{};
    gometry_proj_units_kernel(const_cast<PJ *>(p), units);
    d.phase = Disc::Scaled;
    d.scale = units.factor[0];
    return units.mode[0] == 0 && units.mode[1] == 0 &&
           units.factor[1] == d.scale && std::isfinite(d.scale) && d.scale > 0;
}

static void fill_disc(const Disc &d, const double *x, size_t width,
                      const double *y, size_t height, uint8_t *out) {
    const auto axis = [&](double value, double origin, bool outer) {
        // Keep unitconvert's rounding separate from CLASSIC inv_prepare.
        const double metres = d.scale * value;
        return scan(d.q, (metres - origin) * d.ra, outer, d.sphere);
    };
    std::vector<Scan> columns(width);
    for (size_t i = 0; i < width; ++i)
        columns[i] = axis(x[i], d.x0, !d.q.flip_axis);

    // At fixed Y, a increases with both |tan X| and stretch. Verify the
    // actual rounded components have one valley; do not assume sorted axes
    // or a monotone libm. Search both halves with the original predicate.
    const auto le = [](Scan a, Scan b) {
        return fabs(a.tangent) <= fabs(b.tangent) && a.stretch <= b.stretch;
    };
    auto mid = columns.begin();
    while (mid + 1 != columns.end() && le(mid[1], mid[0]))
        ++mid;
    // With directed rounding, the sign of a component can also matter.
    bool spans = std::fegetround() == FE_TONEAREST;
    for (auto it = mid + 1; spans && it != columns.end(); ++it)
        spans = le(it[-1], it[0]);
    for (size_t j = 0; j < height; ++j, out += width) {
        const Scan row = axis(y[j], d.y0, d.q.flip_axis);
        const auto hit = [&](Scan column) {
            return ray(d.q, column, row).det >= 0.;
        };
        if (!spans) {
            std::transform(columns.begin(), columns.end(), out, hit);
            continue;
        }
        const auto first = std::partition_point(
            columns.begin(), mid, [&](Scan c) { return !hit(c); });
        const auto last = std::partition_point(mid, columns.end(), hit);
        auto *start = out + (first - columns.begin());
        auto *end = out + (last - columns.begin());
        std::fill(out, start, 0);
        std::fill(start, end, 1);
        std::fill(end, out + width, 0);
    }
}
} // namespace

extern "C" int gometry_proj_geos_footprint(PJ *operation, const double *x,
                                           size_t width, const double *y,
                                           size_t height,
                                           uint8_t *out) noexcept {
    Disc d{};
    const int status =
        gometry_proj_visit_stages(operation, PJ_FWD, inspect_disc, &d);
    if (status != 1 || d.phase != Disc::Complete)
        return status < 0 ? -1 : 0;
    try {
        if (width && height)
            fill_disc(d, x, width, y, height, out);
        return 1;
    } catch (...) {
        return -1;
    }
}

#if defined(__clang__) || defined(_MSC_VER)
#ifndef __wasm__
#pragma float_control(pop)
#endif
#elif defined(__GNUC__)
#pragma GCC pop_options
#endif
