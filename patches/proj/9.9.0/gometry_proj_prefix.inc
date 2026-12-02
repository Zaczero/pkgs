// Resolved kernel parameters and geometric laws beside their native owners.
#include <algorithm>
#include <cmath>

#if defined(GOMETRY_AFFINE_OWNER)
void gometry_proj_affine_kernel(PJ *p, GometryProjAffine &out) {
    const auto q = static_cast<const pj_opaque_affine *>(p->opaque);
    const auto matrix = [](const pj_affine_coeffs &c, double *target) {
        const double values[]{c.s11, c.s12, c.s13, 0,       c.s21, c.s22,
                              c.s23, 0,     c.s31, c.s32,   c.s33, 0,
                              0,     0,     0,     c.tscale};
        std::copy(values, values + 16, target);
    };
    matrix(q->forward, out.forward);
    matrix(q->reverse, out.reverse);
    out.offset[0] = q->xoff;
    out.offset[1] = q->yoff;
    out.offset[2] = q->zoff;
    out.offset[3] = q->toff;
}
#elif defined(GOMETRY_AXIS_OWNER)
void gometry_proj_axis_kernel(PJ *p, GometryProjAxis &out) {
    const auto q = static_cast<const pj_axisswap_data *>(p->opaque);
    for (unsigned i = 0; i < 4; ++i) {
        // Native lower-dimensional dispatch preserves unspecified Z/time.
        out.order[i] = q->axis[i] < 4 ? q->axis[i] : i;
        out.sign[i] = q->sign[i];
    }
}
#elif defined(GOMETRY_UNITS_OWNER)
extern "C" double
gometry_proj_scalar_unit(GometryProjScalarUnit unit, int direction,
                         double value) noexcept {
    if (unit.mode == 0)
        return direction > 0 ? value * unit.factor : value / unit.factor;
    return direction > 0
               ? gometry_forward_angular_value(
                     value, unit.quantum_in, unit.quantum_out, unit.factor,
                     unit.mode)
               : gometry_reverse_angular_value(
                     value, unit.quantum_in, unit.quantum_out, unit.factor,
                     unit.mode);
}

void gometry_proj_units_kernel(PJ *p, GometryProjUnits &out) {
    const auto q = static_cast<const pj_opaque_unitconvert *>(p->opaque);
    out.factor[0] = q->x_factor;
    out.factor[1] = q->y_factor;
    out.factor[2] = q->z_factor;
    out.quantum_in[0] = q->x_quantum_in;
    out.quantum_in[1] = q->y_quantum_in;
    out.quantum_out[0] = q->x_quantum_out;
    out.quantum_out[1] = q->y_quantum_out;
    out.mode[0] = q->x_gometry_mode;
    out.mode[1] = q->y_gometry_mode;
    out.time_in = q->t_in_id >= 0 ? time_units[q->t_in_id].id : "";
    out.time_out = q->t_out_id >= 0 ? time_units[q->t_out_id].id : "";
}
#elif defined(GOMETRY_COORDINATE_SET_OWNER)
bool gometry_proj_coordinate_set_kernel(const PJ *p,
                                        GometryProjCoordinateSet &out) {
    if (!p || !p->opaque || p->fwd4d != set_fwd_inv ||
        p->inv4d != set_fwd_inv)
        return false;
    const auto q = static_cast<const Set *>(p->opaque);
    const bool active[]{q->v1, q->v2, q->v3, q->v4};
    const double values[]{q->v1_val, q->v2_val, q->v3_val, q->v4_val};
    for (unsigned axis = 0; axis < 4; ++axis) {
        out.active[axis] = active[axis] ? 1 : 0;
        out.values[axis] = active[axis] ? values[axis] : 0.0;
    }
    return true;
}
#elif defined(GOMETRY_HELMERT_OWNER)
void gometry_proj_helmert_kernel(PJ *p, GometryProjHelmert &out) {
    const auto q = static_cast<const pj_opaque_helmert *>(p->opaque);
    const auto xyz = [](PJ_XYZ v, double *target) {
        target[0] = v.x;
        target[1] = v.y;
        target[2] = v.z;
    };
    const auto opk = [](PJ_OPK v, double *target) {
        target[0] = v.o;
        target[1] = v.p;
        target[2] = v.k;
    };
    xyz(q->xyz, out.translation);
    xyz(q->xyz_0, out.base_translation);
    xyz(q->dxyz, out.translation_rate);
    xyz(q->refp, out.reference);
    opk(q->opk, out.rotation);
    opk(q->opk_0, out.base_rotation);
    opk(q->dopk, out.rotation_rate);
    for (int row = 0; row < 3; ++row)
        for (int column = 0; column < 3; ++column)
            out.matrix[3 * row + column] = q->R[row][column];
    out.scale[0] = q->scale_0;
    out.scale[1] = q->scale;
    out.scale[2] = q->dscale;
    out.theta[0] = q->theta_0;
    out.theta[1] = q->theta;
    out.theta[2] = q->dtheta;
    out.epoch = q->t_epoch;
    out.observation_epoch = q->t_obs;
    out.flags = (q->no_rotation ? 1 : 0) | (q->exact ? 2 : 0) |
                (q->fourparam ? 4 : 0) | (q->is_position_vector ? 8 : 0);
}
#elif defined(GOMETRY_LCC_OWNER)
bool gometry_proj_lcc_kernel(const PJ *p, double *out) {
    if (!p || !p->opaque || p->fwd != lcc_e_forward || p->inv != lcc_e_inverse)
        return false;
    const auto q = static_cast<const pj_lcc_data *>(p->opaque);
    out[0] = q->n;
    out[1] = p->k0 * q->c;
    out[2] = p->k0 * q->rho0;
    return true;
}
#elif defined(GOMETRY_POLAR_OWNER)
bool gometry_proj_polar_kernel(const PJ *p, double *out) {
    if (!p || !p->opaque ||
        !((p->fwd == stere_s_forward && p->inv == stere_s_inverse) ||
          (p->fwd == stere_e_forward && p->inv == stere_e_inverse)))
        return false;
    const auto q = static_cast<const struct pj_stere *>(p->opaque);
    if (q->mode != N_POLE && q->mode != S_POLE)
        return false;
    out[0] = q->mode == N_POLE ? 1.0 : -1.0;
    out[1] = out[0] * q->akm1;
    out[2] = 0.0;
    return true;
}
#elif defined(GOMETRY_MOLL_OWNER)
bool gometry_proj_mollweide_kernel(const PJ *p, GometryProjMollweide &out) {
    if (!p || !p->opaque || p->fwd != moll_s_forward ||
        p->inv != moll_s_inverse || p->es != 0.0)
        return false;
    const auto q = static_cast<const struct pj_moll_data *>(p->opaque);
    out.coefficients[0] = q->C_x;
    out.coefficients[1] = q->C_y;
    out.coefficients[2] = q->C_p;
    out.iterations = MAX_ITER;
    out.tolerance = LOOP_TOL;
    return true;
}
#elif defined(GOMETRY_AZIMUTHAL_OWNER)
bool gometry_proj_azimuthal_kernel(const PJ *p, GometryProjAzimuthal &out) {
    if (!p || !p->opaque)
        return false;
    const bool spherical =
        p->fwd == laea_s_forward && p->inv == laea_s_inverse && p->es == 0;
    const bool ellipsoidal =
        p->fwd == laea_e_forward && p->inv == laea_e_inverse && p->es > 0;
    if (!spherical && !ellipsoidal)
        return false;
    const auto q = static_cast<const struct pj_laea_data *>(p->opaque);
    out.mode = static_cast<int>(q->mode);
    out.threshold = EPS10;
    out.polar_latitude = p->phi0;
    out.snap = EPS10;
    out.radial_floor = spherical ? 0 : 2 * gometry_laea_polar_floor / q->qp;
    out.latitude.scale = 1;
    if (ellipsoidal) {
        // Capture the real series or analytic/Newton branch from latitudes.cpp.
        if (!gometry_proj_authalic_latitude(p, q->apa, q->qp, false,
                                            out.latitude))
            return false;
    }
    switch (q->mode) {
    case pj_laea_ns::N_POLE:
    case pj_laea_ns::S_POLE: {
        out.sin_center = q->mode == pj_laea_ns::N_POLE ? 1 : -1;
        out.cos_center = 0;
        const double radius = spherical ? 1 : std::sqrt(q->qp / 2);
        out.scale[0] = out.scale[1] = radius;
        out.snap = 0;
        break;
    }
    case pj_laea_ns::EQUIT:
        out.sin_center = 0;
        out.cos_center = 1;
        out.scale[0] = spherical ? 1 : q->xmf;
        out.scale[1] = spherical ? 1 : q->ymf;
        out.snap = spherical ? EPS10 : EPS10 / q->rq;
        break;
    case pj_laea_ns::OBLIQ:
        out.sin_center = q->sinb1;
        out.cos_center = q->cosb1;
        out.scale[0] = spherical ? 1 : q->xmf;
        out.scale[1] = spherical ? 1 : q->ymf;
        out.snap = spherical ? EPS10 : EPS10 / q->rq;
        break;
    }
    return true;
}
#elif defined(GOMETRY_CYLINDRICAL_OWNER)
bool gometry_proj_cylindrical_kernel(const PJ *p, GometryProjCylindrical &out) {
    if (!p || !p->opaque)
        return false;
    const bool spherical =
        p->fwd == eqc_s_forward && p->inv == eqc_s_inverse && p->es == 0;
    const bool ellipsoidal =
        p->fwd == eqc_e_forward && p->inv == eqc_e_inverse && p->es != 0;
    if (!spherical && !ellipsoidal)
        return false;
    const auto q = static_cast<const struct pj_eqc_data *>(p->opaque);
    out.longitude_scale = q->rc;
    out.latitude_origin = spherical ? p->phi0 : q->M0;
    out.latitude_multiplier = out.latitude_divisor = 1;
    out.latitude.scale = 1;
    if (ellipsoidal && !gometry_proj_meridional_latitude(q->en, out.latitude))
        return false;
    return true;
}
#elif defined(GOMETRY_ASIN_OWNER)
double gometry_proj_asin_limit() { return ONE_TOL; }
#elif defined(GOMETRY_TRIG_PSEUDOCYLINDRICAL_OWNER)
bool gometry_proj_trig_pseudocylindrical_kernel(
    const PJ *p, GometryProjTrigPseudocylindrical &out) {
    if (!p || !p->opaque || p->fwd != sts_s_forward || p->inv != sts_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_sts *>(p->opaque);
    out.scale[0] = q->C_x;
    out.scale[1] = q->C_y;
    out.latitude_multiplier = q->C_p;
    out.inverse_limit = gometry_proj_asin_limit();
    out.tangent = q->tan_mode;
    return true;
}
#elif defined(GOMETRY_GAUSS_OWNER)
bool gometry_proj_gauss_kernel(const void *data, GometryProjSterea &out) {
    if (!data)
        return false;
    const auto q = static_cast<const struct GAUSS *>(data);
    out.gauss[0] = q->C;
    out.gauss[1] = q->K;
    out.gauss[2] = q->e;
    return true;
}
#elif defined(GOMETRY_STEREA_OWNER)
bool gometry_proj_sterea_kernel(const PJ *p, GometryProjSterea &out) {
    if (!p || !p->opaque || p->fwd != sterea_e_forward ||
        p->inv != sterea_e_inverse)
        return false;
    const auto q = static_cast<const struct pj_opaque *>(p->opaque);
    if (!gometry_proj_gauss_kernel(q->en, out))
        return false;
    out.center[0] = q->sinc0;
    out.center[1] = q->cosc0;
    out.radius = p->k0 * q->R2;
    return true;
}
#elif defined(GOMETRY_ORTHOGRAPHIC_OWNER)
bool gometry_proj_orthographic_kernel(const PJ *p,
                                      GometryProjOrthographic &out) {
    if (!p || !p->opaque)
        return false;
    const bool sphere = p->fwd == ortho_s_forward && p->inv == ortho_s_inverse;
    const bool ellipse = p->fwd == ortho_e_forward && p->inv == ortho_e_inverse;
    if (!sphere && !ellipse)
        return false;
    const auto q = static_cast<const struct pj_ortho_data *>(p->opaque);
    out.center[0] = q->sinph0;
    out.center[1] = q->cosph0;
    out.rotation[0] = q->sinalpha;
    out.rotation[1] = q->cosalpha;
    out.ellipse[0] = q->nu0;
    out.ellipse[1] = q->y_shift;
    out.ellipse[2] = q->y_scale;
    out.eccentricity_squared = p->es;
    out.one_minus_eccentricity_squared = p->one_es;
    out.axis_ratio = p->a / p->b;
    out.scale = p->k0;
    out.origin_latitude = p->phi0;
    out.tolerance = gometry_ortho_tolerance;
    out.inverse_rounding = gometry_ortho_inverse_rounding;
    out.inverse_domain_tolerance = gometry_ortho_inverse_domain_tolerance;
    out.mode = static_cast<int>(q->mode);
    out.ellipsoidal = ellipse;
    return true;
}
#elif defined(GOMETRY_PSEUDOCYLINDRICAL_OWNER)
bool gometry_proj_pseudocylindrical_kernel(const PJ *p,
                                           GometryProjPseudocylindrical &out) {
    if (!p || !p->opaque || p->fwd != eck3_s_forward ||
        p->inv != eck3_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_opaque *>(p->opaque);
    out.scale[0] = q->C_x;
    out.scale[1] = q->C_y;
    out.parameters[0] = q->A;
    out.parameters[1] = q->B;
    out.profile = 0;
    return true;
}
#elif defined(GOMETRY_URMAEV_OWNER)
bool gometry_proj_urmaev_kernel(const PJ *p, GometryProjSinusoidal &out) {
    if (!p || !p->opaque || p->fwd != urmfps_s_forward ||
        p->inv != urmfps_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_urmfps *>(p->opaque);
    out.mode = 2;
    out.parameters[1] = q->n;
    out.latitude_frequency = 1;
    out.scale[0] = gometry_urmaev_x_scale;
    out.scale[1] = q->C_y;
    out.asin_limit = gometry_proj_asin_limit();
    return true;
}
#elif defined(GOMETRY_WAGNER_SINE_OWNER)
bool gometry_proj_wagner_sine_kernel(const PJ *p, GometryProjSinusoidal &out) {
    if (!p || p->fwd != wag2_s_forward || p->inv != wag2_s_inverse)
        return false;
    out.mode = 2;
    out.parameters[1] = gometry_wagner_sine_amplitude;
    out.latitude_frequency = gometry_wagner_sine_frequency;
    out.scale[0] = gometry_wagner_sine_x_scale;
    out.scale[1] = gometry_wagner_sine_y_scale;
    out.asin_limit = gometry_proj_asin_limit();
    return true;
}
#elif defined(GOMETRY_SINUSOIDAL_OWNER)
bool gometry_proj_sinusoidal_kernel(const PJ *p, GometryProjSinusoidal &out) {
    if (!p || !p->opaque)
        return false;
    const bool sphere =
        p->fwd == gn_sinu_s_forward && p->inv == gn_sinu_s_inverse;
    const bool ellipse =
        p->fwd == gn_sinu_e_forward && p->inv == gn_sinu_e_inverse;
    if (!sphere && !ellipse)
        return false;
    const auto q = static_cast<const struct pj_gn_sinu_data *>(p->opaque);
    out.mode = ellipse;
    out.eccentricity_squared = p->es;
    out.pole_tolerance = EPS10;
    out.loop_tolerance = LOOP_TOL;
    out.iterations = MAX_ITER;
    out.asin_limit = gometry_proj_asin_limit();
    out.latitude.scale = 1;
    if (ellipse)
        return gometry_proj_meridional_latitude(q->en, out.latitude);
    out.parameters[0] = q->m;
    out.parameters[1] = q->n;
    out.scale[0] = q->C_x;
    out.scale[1] = q->C_y;
    return true;
}
#elif defined(GOMETRY_PUTNINS_THREE_OWNER)
bool gometry_proj_putnins_three_kernel(const PJ *p,
                                       GometryProjPseudocylindrical &out) {
    if (!p || !p->opaque || p->fwd != putp3_s_forward ||
        p->inv != putp3_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_putp3_data *>(p->opaque);
    out.scale[0] = out.scale[1] = gometry_putp3_scale;
    out.parameters[0] = q->A;
    out.profile = 3;
    return true;
}
#elif defined(GOMETRY_PUTNINS_FIVE_OWNER)
bool gometry_proj_putnins_five_kernel(const PJ *p,
                                      GometryProjPseudocylindrical &out) {
    if (!p || !p->opaque || p->fwd != putp5_s_forward ||
        p->inv != putp5_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_putp5_data *>(p->opaque);
    out.scale[0] = out.scale[1] = gometry_putp5_scale;
    out.parameters[0] = q->A;
    out.parameters[1] = q->B;
    out.parameters[2] = gometry_putp5_quadratic_factor;
    out.profile = 4;
    return true;
}
#elif defined(GOMETRY_WINKEL_ONE_OWNER)
bool gometry_proj_winkel_one_kernel(const PJ *p,
                                    GometryProjPseudocylindrical &out) {
    if (!p || !p->opaque || p->fwd != wink1_s_forward ||
        p->inv != wink1_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_wink1_data *>(p->opaque);
    out.scale[0] = gometry_winkel_one_x_scale;
    out.scale[1] = 1;
    out.parameters[0] = q->cosphi1;
    out.parameters[1] = gometry_winkel_one_inverse_x;
    out.profile = 5;
    return true;
}
#elif defined(GOMETRY_ECKERT_ONE_OWNER)
bool gometry_proj_eckert_one_kernel(const PJ *p,
                                    GometryProjPseudocylindrical &out) {
    if (!p || p->fwd != eck1_s_forward || p->inv != eck1_s_inverse)
        return false;
    out.scale[0] = out.scale[1] = FC;
    out.parameters[0] = RP;
    out.profile = 1;
    return true;
}
#elif defined(GOMETRY_ECKERT_FIVE_OWNER)
bool gometry_proj_eckert_five_kernel(const PJ *p,
                                     GometryProjPseudocylindrical &out) {
    if (!p || p->fwd != eck5_s_forward || p->inv != eck5_s_inverse)
        return false;
    out.scale[0] = XF;
    out.scale[1] = YF;
    out.parameters[0] = RXF;
    out.parameters[1] = RYF;
    out.profile = 2;
    return true;
}
#elif defined(GOMETRY_MERIDIONAL_OWNER)
bool gometry_proj_meridional_latitude(const double *en,
                                      GometryProjLatitude &out) {
    if (!en)
        return false;
    static_assert(static_cast<int>(AuxLat::ORDER) == 6);
    out.kind = 1;
    out.scale = en[0];
    std::copy(en + 1, en + 7, out.forward);
    std::copy(en + 7, en + 13, out.inverse);
    return true;
}
#elif defined(GOMETRY_SIMPLE_CONIC_OWNER)
bool gometry_proj_simple_conic_kernel(const PJ *p,
                                      GometryProjMeridionalCone &out) {
    if (!p || !p->opaque || p->fwd != sconics_s_forward ||
        p->inv != sconics_s_inverse)
        return false;
    const auto q = static_cast<const struct pj_sconics_data *>(p->opaque);
    out.parameters[0] = q->n;
    out.parameters[1] = q->rho_c;
    out.parameters[2] = q->rho_0;
    out.radius_mode = 1;
    out.latitude.scale = 1;
    switch (q->type) {
    case pj_sconics_ns::MURD2:
        out.radius_mode = 2;
        out.radius_parameters[0] = q->sig;
        break;
    case pj_sconics_ns::PCONIC:
        out.radius_mode = 3;
        out.radius_parameters[0] = q->sig;
        out.radius_parameters[1] = q->c1;
        out.radius_parameters[2] = q->c2;
        break;
    case pj_sconics_ns::EULER:
    case pj_sconics_ns::MURD1:
    case pj_sconics_ns::MURD3:
    case pj_sconics_ns::TISSOT:
    case pj_sconics_ns::VITK1:
        break;
    default:
        return false;
    }
    return true;
}
#elif defined(GOMETRY_MERIDIONAL_CONE_OWNER)
bool gometry_proj_meridional_cone_kernel(const PJ *p,
                                         GometryProjMeridionalCone &out) {
    if (!p || !p->opaque || p->fwd != eqdc_e_forward ||
        p->inv != eqdc_e_inverse)
        return false;
    const auto q = static_cast<const struct pj_eqdc_data *>(p->opaque);
    out.parameters[0] = q->n;
    out.parameters[1] = q->c;
    out.parameters[2] = q->rho0;
    out.radius_mode = 0;
    out.latitude.scale = 1;
    return !q->ellips || gometry_proj_meridional_latitude(q->en, out.latitude);
}
#elif defined(GOMETRY_EQUAL_AREA_CYLINDRICAL_OWNER)
bool gometry_proj_equal_area_cylindrical_kernel(const PJ *p,
                                                GometryProjCylindrical &out) {
    if (!p || !p->opaque)
        return false;
    const bool spherical = p->fwd == cea_s_forward && p->inv == cea_s_inverse;
    const bool ellipsoidal = p->fwd == cea_e_forward && p->inv == cea_e_inverse;
    if (!spherical && !ellipsoidal)
        return false;
    const auto q = static_cast<const struct pj_cea_data *>(p->opaque);
    out.longitude_scale = p->k0;
    out.latitude_multiplier = ellipsoidal ? 0.5 * q->qp : 1;
    out.latitude_divisor = p->k0;
    out.latitude_mode = spherical ? 2 : 1;
    out.inverse_tolerance = spherical ? gometry_cea_inverse_tolerance : 0;
    if (ellipsoidal &&
        !gometry_proj_authalic_latitude(p, q->apa, q->qp, true, out.latitude))
        return false;
    return true;
}
#elif defined(GOMETRY_CENTRAL_CYLINDRICAL_OWNER)
bool gometry_proj_central_cylindrical_kernel(const PJ *p,
                                             GometryProjCylindrical &out) {
    if (!p || p->fwd != cc_s_forward || p->inv != cc_s_inverse)
        return false;
    out.longitude_scale = out.latitude_multiplier = out.latitude_divisor = 1;
    out.latitude_mode = 3;
    out.inverse_tolerance = gometry_cc_pole_tolerance;
    return true;
}
#elif defined(GOMETRY_MILLER_CYLINDRICAL_OWNER)
bool gometry_proj_miller_cylindrical_kernel(const PJ *p,
                                            GometryProjCylindrical &out) {
    if (!p || p->fwd != mill_s_forward || p->inv != mill_s_inverse)
        return false;
    out.longitude_scale = out.latitude_multiplier = out.latitude_divisor = 1;
    out.latitude_mode = 4;
    return true;
}
#elif defined(GOMETRY_GALL_CYLINDRICAL_OWNER)
bool gometry_proj_gall_cylindrical_kernel(const PJ *p,
                                          GometryProjCylindrical &out) {
    if (!p || p->fwd != gall_s_forward || p->inv != gall_s_inverse)
        return false;
    out.longitude_scale = XF;
    out.latitude_multiplier = YF;
    out.latitude_divisor = 1;
    out.latitude_mode = 5;
    out.inverse_longitude_multiplier = RXF;
    out.inverse_latitude_multiplier = RYF;
    return true;
}
#elif defined(GOMETRY_EQUAL_AREA_CONE_OWNER)
bool gometry_proj_equal_area_cone_kernel(const PJ *p,
                                         GometryProjEqualAreaCone &out) {
    if (!p || !p->opaque || p->fwd != aea_e_forward || p->inv != aea_e_inverse)
        return false;
    const auto q = static_cast<const struct pj_aea *>(p->opaque);
    out.parameters[0] = q->n;
    out.parameters[1] = q->c;
    out.parameters[2] = q->dd;
    out.parameters[3] = q->rho0;
    out.sine_multiplier = q->ellips ? q->n : q->n2;
    out.inverse_tolerance = DOMAIN_ROUNDING;
    out.latitude.scale = 1;
    out.latitude.qp = q->ellips ? q->qp : 2;
    if (q->ellips) {
        // The installed AEA owner initializes apa only for this actual mode.
        if (q->authalic_series ? !gometry_proj_authalic_latitude(
                                     p, q->apa, q->qp, true, out.latitude)
                               : !gometry_proj_authalic_bracketed_latitude(
                                     p, q->qp, out.latitude))
            return false;
    }
    return true;
}
#elif defined(GOMETRY_AUTHALIC_OWNER)
bool gometry_proj_authalic_bracketed_latitude(const PJ *p, double qp,
                                              GometryProjLatitude &out) {
    if (!p || !std::isfinite(qp) || qp <= 0)
        return false;
    out.kind = 3;
    out.scale = 1;
    out.qp = qp;
    out.eccentricity_squared =
        p->e >= gometry_authalic_spherical_threshold ? p->es : 0;
    return true;
}
bool gometry_proj_authalic_latitude(const PJ *p, const double *apa, double qp,
                                    bool normalized_q,
                                    GometryProjLatitude &out) {
    if (!p || !apa || !std::isfinite(p->n) || !std::isfinite(qp) || qp <= 0)
        return false;
    static_assert(static_cast<int>(AuxLat::ORDER) == 6);
    out.scale = 1;
    out.qp = qp;
    out.eccentricity_squared =
        p->e >= gometry_authalic_spherical_threshold ? p->es : 0;
    if (!(std::fabs(p->n) < gometry_authalic_series_threshold)) {
        // Only the inverse seed exists in this allocation. Retain the actual
        // ten-correction inverse, not AEA's separate safeguarded algorithm.
        out.kind = 4;
        std::copy(apa, apa + 6, out.inverse);
        return true;
    }
    out.kind = normalized_q ? 2 : 1;
    std::copy(apa, apa + 6, out.inverse);
    if (!normalized_q)
        std::copy(apa + 6, apa + 12, out.forward);
    return true;
}
#elif defined(GOMETRY_LONGITUDE_OWNER)
bool gometry_proj_identity_angular_kernel(const PJ *p) noexcept {
    return p && p->fwd == latlong_forward && p->inv == latlong_inverse &&
           p->left == PJ_IO_UNITS_RADIANS && p->right == PJ_IO_UNITS_RADIANS;
}
#elif defined(GOMETRY_OBLIQUE_OWNER)
bool gometry_proj_spherical_rotation_kernel(const PJ *p) noexcept {
    if (!p || !p->opaque)
        return false;
    const bool oblique = p->fwd == o_forward && p->inv == o_inverse;
    const bool transverse = p->fwd == t_forward && p->inv == t_inverse;
    if (!oblique && !transverse)
        return false;
    const auto q = static_cast<const pj_ob_tran_data *>(p->opaque);
    if (!gometry_proj_identity_angular_kernel(q->link) ||
        !std::isfinite(q->lamp) || p->left != PJ_IO_UNITS_RADIANS ||
        p->right != PJ_IO_UNITS_WHATEVER)
        return false;
    // The transverse callbacks use their fixed right-angle rotation. Only the
    // oblique callbacks consume the constructor's sine/cosine pair.
    // The oblique constructor owns this pair as sin/cos of the SAME angle.
    // They describe a geometric rotation, not an exactly orthogonal binary64
    // matrix to be reconstructed or normalized by this inspection query.
    return transverse || (std::isfinite(q->sphip) && std::isfinite(q->cphip));
}
#endif
