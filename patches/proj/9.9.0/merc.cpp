

#include <float.h>
#include <math.h>

#include "proj.h"
#include "proj_internal.h"
#include "gometry_proj_grid.h"
#include <cmath>
#include <math.h>

PROJ_HEAD(merc, "Mercator") "\n\tCyl, Sph&Ell\n\tlat_ts=";
PROJ_HEAD(webmerc, "Web Mercator / Pseudo Mercator") "\n\tCyl, Ell\n\t";

// The callback and immutable numerical loan use these identical scalar bodies.
static double merc_e_y(double phi, double k0, double e) {
    double sphi = sin(phi);
    double cphi = cos(phi);
    return k0 * (asinh(sphi / cphi) - e * atanh(e * sphi));
}

static double merc_s_y(double phi, double k0) {
    return k0 * asinh(tan(phi));
}

static PJ_XY merc_e_forward(PJ_LP lp, PJ *P) { /* Ellipsoidal, forward */
    PJ_XY xy = {0.0, 0.0};
    if (fabs(lp.phi) >= M_HALFPI) {
        proj_errno_set(P, PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN);
        return xy;
    }
    xy.x = P->k0 * lp.lam;
    // Instead of calling tan and sin, call sin and cos which the compiler
    // optimizes to a single call to sincos.
    xy.y = merc_e_y(lp.phi, P->k0, P->e);
    return xy;
}

static PJ_XY merc_s_forward(PJ_LP lp, PJ *P) { /* Spheroidal, forward */
    PJ_XY xy = {0.0, 0.0};
    if (fabs(lp.phi) >= M_HALFPI) {
        proj_errno_set(P, PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN);
        return xy;
    }
    xy.x = P->k0 * lp.lam;
    xy.y = merc_s_y(lp.phi, P->k0);
    return xy;
}

static PJ_LP merc_e_inverse(PJ_XY xy, PJ *P) { /* Ellipsoidal, inverse */
    PJ_LP lp = {0.0, 0.0};
    lp.phi = atan(pj_sinhpsi2tanphi(P->ctx, sinh(xy.y / P->k0), P->e));
    lp.lam = xy.x / P->k0;
    return lp;
}

static PJ_LP merc_s_inverse(PJ_XY xy, PJ *P) { /* Spheroidal, inverse */
    PJ_LP lp = {0.0, 0.0};
    lp.phi = atan(sinh(xy.y / P->k0));
    lp.lam = xy.x / P->k0;
    return lp;
}

bool gometry_proj_mercator_kernel(const PJ *p, GometryProjMercator &out) {
    if (!p || p->fwd3d || p->inv3d || p->fwd4d || p->inv4d ||
        p->left != PJ_IO_UNITS_RADIANS || p->right != PJ_IO_UNITS_CLASSIC)
        return false;
    if (p->fwd == merc_e_forward && p->inv == merc_e_inverse) {
        out.eccentricity = p->e;
        out.ellipsoidal = 1;
    } else if (p->fwd == merc_s_forward && p->inv == merc_s_inverse) {
        out.eccentricity = 0.0;
        out.ellipsoidal = 0;
    } else
        return false;
    out.scale = p->k0;
    out.semi_major = p->a;
    out.inverse_semi_major = p->ra;
    out.false_y = p->y0;
    out.to_metre = p->to_meter;
    out.from_metre = p->fr_meter;
    out.skip_forward_finalize = p->skip_fwd_finalize != 0;
    out.skip_inverse_prepare = p->skip_inv_prepare != 0;
    return true;
}

extern "C" int
gometry_proj_mercator_ordinate(GometryProjMercator profile, int direction,
                              double value, double *out) noexcept {
    if (!out || !(profile.scale > 0) || !std::isfinite(profile.scale) ||
        !(profile.eccentricity >= 0 && profile.eccentricity < 1) ||
        (profile.ellipsoidal != 0 && profile.ellipsoidal != 1))
        return PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE;
    if (direction == 1) {
        if (!std::isfinite(value) || fabs(value) >= M_HALFPI)
            return PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN;
        *out = profile.ellipsoidal
                   ? merc_e_y(value, profile.scale, profile.eccentricity)
                   : merc_s_y(value, profile.scale);
        if (!profile.skip_forward_finalize) {
            *out *= profile.semi_major;
            *out = profile.from_metre * (*out + profile.false_y);
        }
        return 0;
    }
    if (direction == -1) {
        if (std::isnan(value))
            return PROJ_ERR_COORD_TRANSFM_INVALID_COORD;
        if (!profile.skip_inverse_prepare && value == HUGE_VAL)
            return PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN;
        if (!profile.skip_inverse_prepare) {
            value = profile.to_metre * value - profile.false_y;
            value *= profile.inverse_semi_major;
        }
        const double taup = sinh(value / profile.scale);
        int error = 0;
        *out = atan(profile.ellipsoidal
                        ? gometry_proj_sinhpsi2tanphi(
                              taup, profile.eccentricity, &error)
                        : taup);
        return error;
    }
    return PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE;
}

PJ *PJ_PROJECTION(merc) {
    double phits = 0.0;
    int is_phits;

    if ((is_phits = pj_param(P->ctx, P->params, "tlat_ts").i)) {
        phits = fabs(pj_param(P->ctx, P->params, "rlat_ts").f);
        if (phits >= M_HALFPI) {
            proj_log_error(
                P, _("Invalid value for lat_ts: |lat_ts| should be <= 90°"));
            return pj_default_destructor(P,
                                         PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE);
        }
    }

    if (P->es != 0.0) { /* ellipsoid */
        if (is_phits)
            P->k0 = pj_msfn(sin(phits), cos(phits), P->es);
        P->inv = merc_e_inverse;
        P->fwd = merc_e_forward;
    }

    else { /* sphere */
        if (is_phits)
            P->k0 = cos(phits);
        P->inv = merc_s_inverse;
        P->fwd = merc_s_forward;
    }

    return P;
}

PJ *PJ_PROJECTION(webmerc) {

    /* Overriding k_0 with fixed parameter */
    P->k0 = 1.0;

    P->inv = merc_s_inverse;
    P->fwd = merc_s_forward;
    return P;
}
