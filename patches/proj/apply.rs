use std::fs;
use std::path::Path;

#[path = "grid.rs"]
mod grid;

pub(super) const MINIMUM_PROJ_VERSION: &str = "9.9.0";

fn replace_pinned_source(
    source_dir: &Path,
    relative: &str,
    before: &str,
    after: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let path = source_dir.join(relative);
    let text = fs::read_to_string(&path)?;
    let count = text.matches(before).count();
    if count != 1 {
        return Err(format!(
            "bundled PROJ {MINIMUM_PROJ_VERSION} source anchor is not unique in {relative}: expected 1, got {count}"
        )
        .into());
    }
    fs::write(path, text.replacen(before, after, 1))?;
    Ok(())
}

fn replace_pinned_source_section(
    source_dir: &Path,
    relative: &str,
    start: &str,
    end: &str,
    replacement: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let path = source_dir.join(relative);
    let text = fs::read_to_string(&path)?;
    if text.matches(start).count() != 1 {
        return Err(format!(
            "bundled PROJ {MINIMUM_PROJ_VERSION} section start anchor is not unique in {relative}"
        )
        .into());
    }
    let start_index = text.find(start).expect("checked unique section start");
    let (prefix, suffix) = text.split_at(start_index);
    if suffix.matches(end).count() != 1 {
        return Err(format!(
            "bundled PROJ {MINIMUM_PROJ_VERSION} section end anchor is not unique after its start in {relative}"
        )
        .into());
    }
    let end_index = suffix.find(end).expect("checked unique section end");
    let (_, suffix) = suffix.split_at(end_index);
    fs::write(path, format!("{prefix}{replacement}{suffix}"))?;
    Ok(())
}

fn remove_pinned_source_section(
    source_dir: &Path,
    relative: &str,
    start: &str,
    end: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    replace_pinned_source_section(source_dir, relative, start, end, "")
}

/// Apply the exact-meaning CRS fixes to the pinned PROJ source.
///
/// These edits intentionally stay as small source anchors rather than copying
/// generated upstream files. A changed archive, version, or anchor fails the
/// build instead of silently producing a different CRS engine.
pub(super) fn apply_pinned_semantic_patches(
    source_dir: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    // Identical unit scales must retain the supplied ordinate. Multiplying an
    // epoch by seconds-per-year and dividing by that same factor can move an
    // exact event time across a native grid's strict activation boundary.
    // Remove once upstream preserves identical unit scales.
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        r#"double Measure::convertToUnit(const UnitOfMeasure &otherUnit) PROJ_PURE_DEFN {
    return getSIValue() / otherUnit.conversionToSI();
}"#,
        r#"double Measure::convertToUnit(const UnitOfMeasure &otherUnit) PROJ_PURE_DEFN {
    const double factor = otherUnit.conversionToSI();
    if (factor != 0.0 && std::isfinite(factor) &&
        unit().conversionToSI() == factor)
        return value();
    return getSIValue() / factor;
}"#,
    )?;
    // PROJ 9.9.0 checks visibility only on the ellipsoid. Remove when the
    // spherical forward path also rejects points behind the satellite limb.
    replace_pinned_source(
        source_dir,
        "src/projections/geos.cpp",
        "    /* Check visibility*/",
        r#"    // On the unit sphere V is also the surface normal. The satellite
    // (radius_g, 0, 0) must be on or above the tangent plane at V.
    if (Q->radius_g * Vx < 1.0) {
        proj_errno_set(P, PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN);
        return xy;
    }"#,
    )?;
    // Keep the principal-angle guard and ray discriminant identical in the
    // inverse callbacks and the footprint. Both surfaces share one inverse.
    replace_pinned_source_section(
        source_dir,
        "src/projections/geos.cpp",
        "static PJ_LP geos_s_inverse(",
        "PJ *PJ_PROJECTION(geos)",
        include_str!("9.9.0/gometry_proj_geos.inc"),
    )?;
    for callback in ["geos_s_inverse", "geos_e_inverse"] {
        replace_pinned_source(
            source_dir,
            "src/projections/geos.cpp",
            &format!("P->inv = {callback};"),
            "P->inv = geos_inverse;",
        )?;
    }
    // PROJ 9.9.0 snaps a nonzero inverse radius to its center and loses the
    // complementary angle at large radii. Its constructor also treats nearby
    // origins as exact equator/poles. Remove when upstream preserves those
    // origins and computes the inverse without those losses.
    replace_pinned_source_section(
        source_dir,
        "src/projections/gnom.cpp",
        "static PJ_LP gnom_s_inverse(",
        "static PJ_XY gnom_e_forward(",
        r#"static PJ_LP gnom_s_inverse(PJ_XY xy, PJ *P) {
    const auto *Q = static_cast<const struct pj_gnom_data *>(P->opaque);
    if (xy.x == 0.0 && xy.y == 0.0)
        return PJ_LP{0.0, P->phi0};

    // Scale before rotation and hypot: even two finite near-maximum inputs
    // can overflow their norm or an unscaled rotated component.
    const double scale = fmax(1.0, fmax(fabs(xy.x), fabs(xy.y)));
    const double x = xy.x / scale;
    const double y = xy.y / scale;
    const double origin = 1.0 / scale;
    double sinphi0, cosphi0;
    switch (Q->mode) {
    case pj_gnom_ns::EQUIT:
        sinphi0 = 0.0;
        cosphi0 = 1.0;
        break;
    case pj_gnom_ns::N_POLE:
        sinphi0 = 1.0;
        cosphi0 = 0.0;
        break;
    case pj_gnom_ns::S_POLE:
        sinphi0 = -1.0;
        cosphi0 = 0.0;
        break;
    case pj_gnom_ns::OBLIQ:
        sinphi0 = Q->sinph0;
        cosphi0 = Q->cosph0;
        break;
    }
    const double qx = origin * cosphi0 - y * sinphi0;
    const double qz = origin * sinphi0 + y * cosphi0;
    return PJ_LP{atan2(x, qx), atan2(qz, hypot(qx, x))};
}

"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/projections/gnom.cpp",
        "if (fabs(fabs(P->phi0) - M_HALFPI) < EPS10)",
        "if (fabs(P->phi0) == M_HALFPI)",
    )?;
    replace_pinned_source(
        source_dir,
        "src/projections/gnom.cpp",
        "else if (fabs(P->phi0) < EPS10)",
        "else if (P->phi0 == 0.0)",
    )?;
    // PROJ 9.9.0 drops the bound endpoint epochs while adding visualization
    // axis swaps and treats a bound target epoch as requiring an input time.
    // Remove when upstream normalization retains both bindings and the query
    // agrees with native instantiation.
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/singleoperation.cpp",
        "    return d->requiresPerCoordinateInputTime_ &&\n           !d->sourceCoordinateEpoch_->has_value();",
        "    return d->requiresPerCoordinateInputTime_ &&\n           !d->sourceCoordinateEpoch_->has_value() &&\n           !d->targetCoordinateEpoch_->has_value();",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/singleoperation.cpp",
        "    return ConcatenatedOperation::create(properties, flattenOps,\n                                         coordinateOperationAccuracies());",
        "    auto normalized = ConcatenatedOperation::create(\n        properties, flattenOps, coordinateOperationAccuracies());\n    normalized->setSourceCoordinateEpoch(sourceCoordinateEpoch());\n    normalized->setTargetCoordinateEpoch(targetCoordinateEpoch());\n    return normalized;",
    )?;
    // Zero is a valid decimal year, not an absence sentinel. PROJ's formatters
    // must use the optional epoch bindings when emitting their time steps.
    for (relative, indent) in [
        ("src/iso19111/operation/concatenatedoperation.cpp", "    "),
        ("src/iso19111/operation/singleoperation.cpp", "        "),
        ("src/iso19111/operation/singleoperation.cpp", "            "),
    ] {
        let before = format!(
            "\n{indent}if (sourceYear > 0 && targetYear == 0)\n\
             {indent}    targetYear = sourceYear;\n\
             {indent}else if (targetYear > 0 && sourceYear == 0)\n\
             {indent}    sourceYear = targetYear;\n\
             {indent}if (sourceYear > 0) {{"
        );
        let after = format!(
            "\n{indent}if (sourceCoordinateEpoch().has_value() && !targetCoordinateEpoch().has_value())\n\
             {indent}    targetYear = sourceYear;\n\
             {indent}else if (targetCoordinateEpoch().has_value() && !sourceCoordinateEpoch().has_value())\n\
             {indent}    sourceYear = targetYear;\n\
             {indent}if (sourceCoordinateEpoch().has_value() || targetCoordinateEpoch().has_value()) {{"
        );
        replace_pinned_source(source_dir, relative, &before, &after)?;
        replace_pinned_source(
            source_dir,
            relative,
            &format!("\n{indent}if (targetYear > 0) {{\n{indent}    formatter->addStep(\"set\");"),
            &format!(
                "\n{indent}if (sourceCoordinateEpoch().has_value() || targetCoordinateEpoch().has_value()) {{\n{indent}    formatter->addStep(\"set\");"
            ),
        )?;
    }

    // PROJ 9.9.0 can enter a child grid while parent interpolation still
    // succeeds. Reselect at each inverse iterate and retain the target on
    // the iterate's longitude branch. Remove when upstream provides the fix.
    replace_pinned_source(
        source_dir,
        "src/transformations/gridshift.cpp",
        "        PJ_XY diff;\n        do {\n            shift = grid_interpolate(ctx, type, guess, grid,",
        r#"        PJ_XY diff;
        do {
            const PJ_XYZ location{guess.x, guess.y, 0};
            auto selectedGridSet = gridset;
            const auto selectedGrid = findGrid(type, location, selectedGridSet);
            if (selectedGrid && selectedGrid != grid &&
                !selectedGrid->isNullGrid()) {
                grid = selectedGrid;
                gridset = selectedGridSet;
                const auto normalizedGuess = normalizeX(grid, location, extent);
                normalized_in.x += normalizedGuess.x - guess.x;
                guess = normalizedGuess;
            }
            shift = grid_interpolate(ctx, type, guess, grid,"#,
    )?;

    for (before, after) in [
        (
            "    double Zb;     /* Radius vector in polar coord. systems  */",
            "    double Cn0;    /* Rectifying latitude of the origin */",
        ),
        (
            "        xy.y = Q->Qn * Cn + Q->Zb; /* Northing */",
            "        xy.y = Q->Qn * (Cn - Q->Cn0); /* Northing relative to the origin */",
        ),
        (
            "    double Cn = (xy.y - Q->Zb) / Q->Qn;",
            "    double Cn = xy.y / Q->Qn + Q->Cn0;",
        ),
        (
            "    /* Origin northing minus true northing at the origin latitude */\n    /* i.e. true northing = N - P->Zb                         */\n    Q->Zb = -Q->Qn * pj_auxlat_convert(Z, Q->gtu, PROJ_ETMERC_ORDER);",
            "    /* Subtract the origin before scaling: a fused product must not\n     * cancel against a separately rounded product at the origin. */\n    Q->Cn0 = pj_auxlat_convert(Z, Q->gtu, PROJ_ETMERC_ORDER);",
        ),
    ] {
        replace_pinned_source(source_dir, "src/projections/tmerc.cpp", before, after)?;
    }

    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    double xy_factor; /* unit conversion factor for horizontal components */",
        "    double x_factor;\n    double y_factor; /* unit conversion factor for horizontal components */",
    )?;

    replace_pinned_source(
        source_dir,
        "src/proj_internal.h",
        "    bool forceOver = false;\n    int epsg_file_exists = -1;",
        "    bool forceOver = false;\n    bool gometryDefaultAngularUnits = false;\n    void *gometryMapObserver = nullptr;\n    int epsg_file_exists = -1;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/proj_internal.h",
        "    int iCurCoordOp = -1;",
        "    int iCurCoordOp = -1;\n    bool gometryIdentityPhase = false;\n    double gometryIdentityPhaseHigh = 0.0;\n    double gometryIdentityPhaseLow = 0.0;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/ctx.cpp",
        "      forceOver(other.forceOver), epsg_file_exists(other.epsg_file_exists),",
        "      forceOver(other.forceOver),\n      gometryDefaultAngularUnits(other.gometryDefaultAngularUnits),\n      epsg_file_exists(other.epsg_file_exists),",
    )?;
    replace_pinned_source(
        source_dir,
        "src/proj_internal.h",
        "#ifndef DO_NOT_DEFINE_PROJ_HEAD",
        "extern \"C\" double gometry_proj_conventional_period(double) noexcept;\nextern \"C\" double gometry_adjust_longitude_rotation_degrees(double, double, double, double, double, int) noexcept;\nextern \"C\" void gometry_proj_configure_default_noop_phase(PJ_CONTEXT *, PJ *, const PJ *, const PJ *) noexcept;\n\n#ifndef DO_NOT_DEFINE_PROJ_HEAD",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/crs.cpp",
        "using namespace NS_PROJ::internal;",
        "extern \"C\" double gometry_proj_conventional_period(double) noexcept;\n\nusing namespace NS_PROJ::internal;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/malloc.cpp",
        "    skipNonInstantiable = other.skipNonInstantiable;",
        "    skipNonInstantiable = other.skipNonInstantiable;\n    gometryIdentityPhase = other.gometryIdentityPhase;\n    gometryIdentityPhaseHigh = other.gometryIdentityPhaseHigh;\n    gometryIdentityPhaseLow = other.gometryIdentityPhaseLow;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "PJ_COORD proj_trans(PJ *P, PJ_DIRECTION direction, PJ_COORD coord) {",
        r#"static double gometry_add_phase(double value, double phaseHigh,
                                 double phaseLow) {
    if (!std::isfinite(value))
        return value;
    const auto twoSum = [](double a, double b) {
        const double sum = a + b;
        const double bVirtual = sum - a;
        const double error = (a - (sum - bVirtual)) + (b - bVirtual);
        return std::pair<double, double>(sum, error);
    };
    const auto first = twoSum(value, phaseHigh);
    const auto second = twoSum(first.second, phaseLow);
    const auto third = twoSum(first.first, second.first);
    return third.first + (third.second + second.second);
}

PJ_COORD proj_trans(PJ *P, PJ_DIRECTION direction, PJ_COORD coord) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "#include <limits>",
        "#include <limits>\n#include <utility>",
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "    if (P->inverted)\n        direction = pj_opposite_direction(direction);\n\n    if (P->iso_obj != nullptr && !P->iso_obj_is_coordinate_operation) {",
        "    if (P->inverted)\n        direction = pj_opposite_direction(direction);\n    if (P->gometryIdentityPhase) {\n        const double sign = direction == PJ_FWD ? 1.0 : -1.0;\n        coord.xyzt.x = gometry_add_phase(\n            coord.xyzt.x, sign * P->gometryIdentityPhaseHigh,\n            sign * P->gometryIdentityPhaseLow);\n    }\n\n    if (P->iso_obj != nullptr && !P->iso_obj_is_coordinate_operation) {",
    )?;
    // A dispatcher has no iso_obj. Check the actual candidate, including a
    // projection-domain miss: it must not mask a required epoch. Keep normal
    // retries for unavailable grids. A bad coordinate is not a missing best
    // operation and must not consume the dispatcher's one-shot grid warning.
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "            PJ_COORD res = coord;\n            if (alt.pj->hasCoordinateEpoch)\n                coord.xyzt.t = alt.pj->coordinateEpoch;",
        "            PJ_COORD res = coord;\n            if (alt.pj->hasCoordinateEpoch)\n                res.xyzt.t = alt.pj->coordinateEpoch;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "            if (proj_errno(alt.pj) == PROJ_ERR_OTHER_NETWORK_ERROR) {",
        r#"            const int status = proj_errno(alt.pj);
            const bool domain = status == PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN;
            if (status == PROJ_ERR_COORD_TRANSFM_MISSING_TIME ||
                ((res.xyzt.x != HUGE_VAL || domain) && coord.xyzt.t == HUGE_VAL &&
                 !alt.pj->hasCoordinateEpoch &&
                 proj_coordoperation_requires_per_coordinate_input_time(P->ctx, alt.pj))) {
                proj_errno_set(P, PROJ_ERR_COORD_TRANSFM_MISSING_TIME);
                return proj_coord_error();
            }
            if (status == PROJ_ERR_OTHER_NETWORK_ERROR) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "            } else if (P->errorIfBestTransformationNotAvailable ||\n                       P->warnIfBestTransformationNotAvailable) {",
        r#"            } else if (domain || status == PROJ_ERR_COORD_TRANSFM_INVALID_COORD) {
                if (P->errorIfBestTransformationNotAvailable)
                    return res;
            } else if (P->errorIfBestTransformationNotAvailable ||
                       P->warnIfBestTransformationNotAvailable) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "                    if (direction == PJ_FWD) {\n                        pj_fwd4d(coord, alt.pj);\n                    } else {\n                        pj_inv4d(coord, alt.pj);\n                    }\n                    return coord;",
        r#"                    proj_errno_reset(P);
                    PJ_COORD res = coord;
                    if (alt.pj->hasCoordinateEpoch)
                        res.xyzt.t = alt.pj->coordinateEpoch;
                    if (direction == PJ_FWD) {
                        pj_fwd4d(res, alt.pj);
                    } else {
                        pj_inv4d(res, alt.pj);
                    }
                    if ((res.xyzt.x != HUGE_VAL ||
                         proj_errno(alt.pj) == PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN) &&
                        coord.xyzt.t == HUGE_VAL && !alt.pj->hasCoordinateEpoch &&
                        proj_coordoperation_requires_per_coordinate_input_time(P->ctx, alt.pj)) {
                        proj_errno_set(P, PROJ_ERR_COORD_TRANSFM_MISSING_TIME);
                        return proj_coord_error();
                    }
                    return res;"#,
    )?;
    // NO_OPERATION alone does not say why the best candidate failed. Keep
    // PROJ's public errno intact and use the selector's actual grid lookup.
    replace_pinned_source(
        source_dir,
        "src/proj_internal.h",
        "    int iCurCoordOp = -1;",
        "    int iCurCoordOp = -1;\n    bool gometryMissingGrid = false;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "            msg += \" Grid \";",
        "            P->gometryMissingGrid = true;\n            msg += \" Grid \";",
    )?;
    replace_pinned_source(
        source_dir,
        "src/trans.cpp",
        "                pj_warn_about_missing_grid(alt.pj);",
        "                alt.pj->gometryMissingGrid = false;\n                pj_warn_about_missing_grid(alt.pj);\n                P->gometryMissingGrid = alt.pj->gometryMissingGrid;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/info.cpp",
        "#include \"filemanager.hpp\"",
        "#include \"filemanager.hpp\"\n#include <cstring>",
    )?;
    replace_pinned_source(
        source_dir,
        "src/info.cpp",
        "    /* coordinate operation description */",
        "    /* coordinate operation description */\n    bool gometryDefinitionUnavailable = P->gometryIdentityPhase;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/info.cpp",
        "    /* projection id */",
        "    gometryDefinitionUnavailable =\n        gometryDefinitionUnavailable || P->gometryIdentityPhase;\n\n    /* projection id */",
    )?;
    replace_pinned_source(
        source_dir,
        "src/info.cpp",
        "    /* projection definition */\n    if (P->def_full)\n        def = P->def_full;\n    else\n        def = pj_get_def(P, 0); /* pj_get_def takes a non-const PJ pointer */\n    if (nullptr == def)\n        pjinfo.definition = empty;\n    else\n        pjinfo.definition = pj_shrink(def);\n    /* Make proj_destroy clean this up eventually */\n    P->def_full = def;",
        "    /* projection definition */\n    if (gometryDefinitionUnavailable) {\n        pjinfo.definition = nullptr;\n    } else {\n        if (P->def_full)\n            def = P->def_full;\n        else\n            def = pj_get_def(P, 0); /* pj_get_def takes a non-const PJ pointer */\n        if (nullptr == def)\n            pjinfo.definition = empty;\n        else if (std::strstr(def, \"gometry_ang_\") != nullptr)\n            pjinfo.definition = nullptr;\n        else\n            pjinfo.definition = pj_shrink(def);\n        /* Make proj_destroy clean this up eventually */\n        P->def_full = def;\n    }",
    )?;
    replace_pinned_source(
        source_dir,
        "include/proj/io.hpp",
        "    PROJ_INTERNAL Convention convention() const;",
        "    PROJ_INTERNAL Convention convention() const;\n    PROJ_INTERNAL PROJStringFormatter &setGometryDefaultAngularUnits(bool enabled);\n    PROJ_INTERNAL bool gometryDefaultAngularUnits() const;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        "    bool legacyCRSToCRSContext_ = false;",
        "    bool legacyCRSToCRSContext_ = false;\n    bool gometryDefaultAngularUnits_ = false;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        "bool PROJStringFormatter::getCRSExport() const { return d->crsExport_; }",
        "bool PROJStringFormatter::getCRSExport() const { return d->crsExport_; }\n\nPROJStringFormatter &PROJStringFormatter::setGometryDefaultAngularUnits(bool enabled) {\n    d->gometryDefaultAngularUnits_ = enabled;\n    return *this;\n}\n\nbool PROJStringFormatter::gometryDefaultAngularUnits() const {\n    return d->gometryDefaultAngularUnits_;\n}",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/c_api.cpp",
        "                auto projString = coordop->exportToPROJString(formatter.get());",
        "                formatter->setGometryDefaultAngularUnits(ctx->gometryDefaultAngularUnits);\n                auto projString = coordop->exportToPROJString(formatter.get());",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/singleoperation.cpp",
        "        bool done = false;\n        if (offsetDeg != 0.0) {",
        r#"        if (formatter->gometryDefaultAngularUnits()) {
            const auto &sourcePM = sourceCRSGeog->primeMeridian()->longitude();
            const auto &targetPM = targetCRSGeog->primeMeridian()->longitude();
            offsetDeg = gometry_adjust_longitude_rotation_degrees(
                offsetDeg, sourcePM.value(),
                sourcePM.unit().conversionToSI(), targetPM.value(),
                targetPM.unit().conversionToSI(),
                sourcePM.unit() == targetPM.unit());
        }
        bool done = false;
        if (offsetDeg != 0.0) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    point.xy.x *= Q->xy_factor;\n    point.xy.y *= Q->xy_factor;",
        r#"    point.xy.x = Q->x_gometry_mode == 0
                      ? point.xy.x * Q->x_factor
                      : gometry_forward_angular_value(
                            point.xy.x, Q->x_quantum_in,
                            Q->x_quantum_out, Q->x_factor,
                            Q->x_gometry_mode);
    point.xy.y = Q->y_gometry_mode == 0
                     ? point.xy.y * Q->y_factor
                     : gometry_forward_angular_value(
                           point.xy.y, Q->y_quantum_in,
                           Q->y_quantum_out, Q->y_factor,
                           Q->y_gometry_mode);"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    point.xy.x /= Q->xy_factor;\n    point.xy.y /= Q->xy_factor;",
        r#"    point.xy.x = Q->x_gometry_mode == 0
                      ? point.xy.x / Q->x_factor
                      : gometry_reverse_angular_value(
                            point.xy.x, Q->x_quantum_in,
                            Q->x_quantum_out, Q->x_factor,
                            Q->x_gometry_mode);
    point.xy.y = Q->y_gometry_mode == 0
                     ? point.xy.y / Q->y_factor
                     : gometry_reverse_angular_value(
                           point.xy.y, Q->y_quantum_in,
                           Q->y_quantum_out, Q->y_factor,
                           Q->y_gometry_mode);"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    Q->xy_factor = 1.0;",
        "    Q->x_factor = 1.0;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "        Q->xy_factor = f;",
        "        Q->x_factor = f;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "        Q->xy_factor /= f;",
        "        Q->x_factor /= f;",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    if ((name = pj_param(P->ctx, P->params, \"sz_in\").s) != nullptr) {",
        r#"    Q->y_factor = Q->x_factor;
     auto axisFactor = [P](const char *key, const char *numericKey, double &factor, bool inverse) {
         const char *name = pj_param(P->ctx, P->params, key).s;
         if (!name) return;
         double value = get_unit_conversion_factor(P, name, nullptr, nullptr);
         if (value == 0) value = pj_param(P->ctx, P->params, numericKey).f;
         factor = inverse ? factor / value : factor * value;
     };
    axisFactor("sx_in", "dx_in", Q->x_factor, false);
    axisFactor("sy_in", "dy_in", Q->y_factor, false);
    axisFactor("sx_out", "dx_out", Q->x_factor, true);
    axisFactor("sy_out", "dy_out", Q->y_factor, true);
    if ((name = pj_param(P->ctx, P->params, "sz_in").s) != nullptr) {"#,
    )?;

    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    double y_factor; /* unit conversion factor for horizontal components */\n    double z_factor;",
        r#"    double y_factor; /* unit conversion factor for horizontal components */
    double x_quantum_in = 0;
    double x_quantum_out = 0;
    double y_quantum_in = 0;
    double y_quantum_out = 0;
    int x_gometry_mode = 0;
    int y_gometry_mode = 0;
    double z_factor;"#,
    )?;

    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "#include <errno.h>",
        "#include <errno.h>\n#include <cstring>\n#include <cstdlib>",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "};\n} // anonymous namespace\n\n/***********************************************************************/\nstatic int is_leap_year(long year) {",
        r#"};

static double gometry_scaled_angular_value(double value, double inputQuantum,
                                           double outputQuantum) {
    if (value == 0.0)
        return value;
    if (value == inputQuantum)
        return outputQuantum;
    if (value == -inputQuantum)
        return -outputQuantum;
    int valueExponent = 0;
    int inputExponent = 0;
    int outputExponent = 0;
    const double valueMantissa = std::frexp(value, &valueExponent);
    const double inputMantissa = std::frexp(inputQuantum, &inputExponent);
    const double outputMantissa = std::frexp(outputQuantum, &outputExponent);
    const double mantissa = (valueMantissa / inputMantissa) * outputMantissa;
    return std::scalbn(mantissa,
                       valueExponent - inputExponent + outputExponent);
}

static double gometry_forward_angular_value(double value, double inputQuantum,
                                            double outputQuantum, double factor,
                                            int mode) {
    if (mode == 1) {
        if (value == inputQuantum)
            return outputQuantum;
        if (value == -inputQuantum)
            return -outputQuantum;
        return value * factor;
    }
    if (mode == 2) {
        if (value == inputQuantum)
            return outputQuantum;
        if (value == -inputQuantum)
            return -outputQuantum;
        return value / factor;
    }
    return gometry_scaled_angular_value(value, inputQuantum, outputQuantum);
}

static double gometry_reverse_angular_value(double value, double inputQuantum,
                                            double outputQuantum, double factor,
                                            int mode) {
    if (mode == 1) {
        if (value == outputQuantum)
            return inputQuantum;
        if (value == -outputQuantum)
            return -inputQuantum;
        return value / factor;
    }
    if (mode == 2) {
        if (value == outputQuantum)
            return inputQuantum;
        if (value == -outputQuantum)
            return -inputQuantum;
        return value * factor;
    }
    return gometry_scaled_angular_value(value, outputQuantum, inputQuantum);
}

} // anonymous namespace

/***********************************************************************/
static int is_leap_year(long year) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    return 0.0;\n}\n\n/***********************************************************************/\nPJ *PJ_CONVERSION(unitconvert, 0) {",
        r#"    /***********************************************************************/
    return 0.0;
}

static bool gometry_private_angular_unit(PJ *P, const char *name,
                                         double &factor, double &period) {
    if (!P->ctx->gometryDefaultAngularUnits || name == nullptr)
        return false;
    constexpr const char *periodPrefix = "gometry_ang_p_";
    constexpr const char *factorPrefix = "gometry_ang_f_";
    const char *number = nullptr;
    bool hasPeriod = false;
    if (std::strncmp(name, periodPrefix, std::strlen(periodPrefix)) == 0) {
        number = name + std::strlen(periodPrefix);
        hasPeriod = true;
    } else if (std::strncmp(name, factorPrefix, std::strlen(factorPrefix)) == 0) {
        number = name + std::strlen(factorPrefix);
    } else {
        return false;
    }
    char *end = nullptr;
    const double value = std::strtod(number, &end);
    if (end == number || *end != '\0' || !std::isfinite(value) || value <= 0.0)
        return false;
    period = hasPeriod ? value : 0.0;
    factor = hasPeriod ? (2.0 * M_PI) / value : value;
    return std::isfinite(factor) && factor > 0.0;
}

static double get_unit_conversion_factor(PJ *P, const char *name,
                                         int *p_is_linear,
                                         const char **p_normalized_name) {
    double factor = 0.0;
    double period = 0.0;
    int local_is_linear = -1;
    int *is_linear = p_is_linear ? p_is_linear : &local_is_linear;
    if (gometry_private_angular_unit(P, name, factor, period)) {
        if (p_normalized_name)
            *p_normalized_name = "GometryAngular";
        *is_linear = 0;
        return factor;
    }
    factor = get_unit_conversion_factor(name, is_linear, p_normalized_name);
    if (factor != 0.0 && P->ctx->gometryDefaultAngularUnits &&
        *is_linear == 0) {
        period = gometry_proj_conventional_period(factor);
        if (period > 0.0)
            factor = (2.0 * M_PI) / period;
    }
    return factor;
}

static bool gometry_angular_quantum(PJ *P, const char *name, bool longitude,
                                    double &quantum) {
    if (!P->ctx->gometryDefaultAngularUnits || name == nullptr)
        return false;
    double factor = 0.0;
    double period = 0.0;
    int isLinear = -1;
    if (!gometry_private_angular_unit(P, name, factor, period)) {
        factor = get_unit_conversion_factor(name, &isLinear, nullptr);
        if (factor == 0.0 || isLinear != 0)
            return false;
        period = gometry_proj_conventional_period(factor);
    }
    if (period > 0.0) {
        quantum = longitude ? period / 2.0 : period / 4.0;
    } else {
        quantum = (longitude ? M_PI : M_HALFPI) / factor;
    }
    return std::isfinite(quantum) && quantum > 0.0;
}

static int gometry_angular_mode(double inputQuantum, double outputQuantum,
                                double &factor) {
    const double multiply = outputQuantum / inputQuantum;
    if (std::isfinite(multiply) && multiply > 0.0 &&
        inputQuantum * multiply == outputQuantum &&
        outputQuantum / multiply == inputQuantum) {
        factor = multiply;
        return 1;
    }
    const double divide = inputQuantum / outputQuantum;
    if (std::isfinite(divide) && divide > 0.0 &&
        inputQuantum / divide == outputQuantum &&
        outputQuantum * divide == inputQuantum) {
        factor = divide;
        return 2;
    }
    return 3;
}

static const char *gometry_axis_unit(PJ *P, const char *axisKey,
                                    const char *xyKey) {
    const char *axis = pj_param(P->ctx, P->params, axisKey).s;
    return axis ? axis : pj_param(P->ctx, P->params, xyKey).s;
}

static void gometry_prepare_unitconvert(PJ *P,
                                        struct pj_opaque_unitconvert *Q) {
    const char *xIn = gometry_axis_unit(P, "sx_in", "sxy_in");
    const char *yIn = gometry_axis_unit(P, "sy_in", "sxy_in");
    const char *xOut = gometry_axis_unit(P, "sx_out", "sxy_out");
    const char *yOut = gometry_axis_unit(P, "sy_out", "sxy_out");
    if (gometry_angular_quantum(P, xIn, true, Q->x_quantum_in) &&
        gometry_angular_quantum(P, xOut, true, Q->x_quantum_out)) {
        Q->x_gometry_mode =
            gometry_angular_mode(Q->x_quantum_in, Q->x_quantum_out, Q->x_factor);
    }
     if (gometry_angular_quantum(P, yIn, false, Q->y_quantum_in) &&
         gometry_angular_quantum(P, yOut, false, Q->y_quantum_out)) {
         Q->y_gometry_mode =
             gometry_angular_mode(Q->y_quantum_in, Q->y_quantum_out, Q->y_factor);
     }
 }

/***********************************************************************/
PJ *PJ_CONVERSION(unitconvert, 0) {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "f = get_unit_conversion_factor(name, &xy_in_is_linear,",
        "f = get_unit_conversion_factor(P, name, &xy_in_is_linear,",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "f = get_unit_conversion_factor(name, &xy_out_is_linear,",
        "f = get_unit_conversion_factor(P, name, &xy_out_is_linear,",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "f = get_unit_conversion_factor(name, &z_in_is_linear,",
        "f = get_unit_conversion_factor(P, name, &z_in_is_linear,",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "f = get_unit_conversion_factor(name, &z_out_is_linear,",
        "f = get_unit_conversion_factor(P, name, &z_out_is_linear,",
    )?;
    replace_pinned_source(
        source_dir,
        "src/conversions/unitconvert.cpp",
        "    return P;\n}",
        "    gometry_prepare_unitconvert(P, Q);\n    return P;\n}",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        "    return name() == other.name();",
        "    return name() == other.name() && type() == other.type() && conversionToSI() == other.conversionToSI();",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        "    return name() != other.name();",
        "    return !operator==(other);",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        r#"            if (::fabs(proj_units[i].factor - conversionToSI()) <
                1e-10 * conversionToSI()) {"#,
        "            if (proj_units[i].factor == conversionToSI()) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        r#"            if (::fabs(proj_angular_units[i].factor - conversionToSI()) <
                1e-10 * conversionToSI()) {"#,
        "            if (proj_angular_units[i].factor == conversionToSI()) {",
    )?;
    // GDAL and stock PROJ write unit scales and measures with only 14–15
    // significant digits. Accept the actual serialized catalogue numbers in
    // identification only, never a tolerance around user input. Do not snap
    // parsed factors or relax operational equivalence: both
    // would silently change coordinates. Only the synchronous public identify
    // call opts in, never PROJ's own internal searches during operation setup.
    replace_pinned_source(
        source_dir,
        "src/iso19111/c_api.cpp",
        "using namespace NS_PROJ::internal;",
        r#"using namespace NS_PROJ::internal;

thread_local bool gometry_identifying_crs = false;"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/c_api.cpp",
        "            auto res = crs->identify(factory);",
        r#"            auto res = [&]() {
                struct Scope {
                    bool previous = gometry_identifying_crs;
                    Scope() { gometry_identifying_crs = true; }
                    ~Scope() { gometry_identifying_crs = previous; }
                } scope;
                return crs->identify(factory);
            }();"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        "using namespace NS_PROJ::internal;",
        r#"#include <sstream>
using namespace NS_PROJ::internal;

extern thread_local bool gometry_identifying_crs;

// Match the stock PROJ writer, not a symmetric rounding of both operands:
// 500000.00000000006 would round to 500000, but not the other way round.
static bool gometry_catalogue_number(double input, double reference) {
    if (input == reference) return true;
    if (!std::isfinite(reference) || !std::isfinite(input)) return false;
    std::ostringstream stream;
    stream.imbue(std::locale::classic());
    stream.precision(15);
    stream << reference;
    if (stream.str().find("9999999999") != std::string::npos) {
        stream.str("");
        stream.clear();
        stream.precision(14);
        stream << reference;
    }
    bool ok = false;
    const double serialized = c_locale_stod(stream.str(), ok);
    return ok && input == serialized;
}"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        r#"    return std::fabs(conversionToSI() - other.conversionToSI()) <=
           1e-10 * std::fabs(conversionToSI());"#,
        r#"    return type() == other.type() &&
           (conversionToSI() == other.conversionToSI() ||
            (gometry_identifying_crs && ci_equal(name(), other.name()) &&
             gometry_catalogue_number(conversionToSI(), other.conversionToSI())));"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/common.cpp",
        "    return std::fabs(SIValue - otherSIValue) <=\n           maxRelativeError * std::fabs(SIValue);",
        r#"    (void)maxRelativeError;
    // Multiplication by the same scale can collapse adjacent input doubles.
    if (unit()._isEquivalentTo(other.unit(), criterion))
        return value() == other.value() ||
               (gometry_identifying_crs &&
                gometry_catalogue_number(value(), other.value()));
    return SIValue == otherSIValue;"#,
    )?;

    // Keep the catalogue on the right, including when PROJ searches by
    // ellipsoid or compares a bound CRS's transformation to candidate ops.
    for (before, after) in [
        (
            "crsDatum->ellipsoid()->_isEquivalentTo(\n                                    ellps.get(),",
            "thisEllipsoid->_isEquivalentTo(\n                                    crsDatum->ellipsoid().get(),",
        ),
        (
            "crsDatum->primeMeridian()->_isEquivalentTo(\n                                    thisDatum->primeMeridian().get(),",
            "thisDatum->primeMeridian()->_isEquivalentTo(\n                                    crsDatum->primeMeridian().get(),",
        ),
        (
            "opNormalized->_isEquivalentTo(\n                            refTransf.get(),",
            "refTransf->_isEquivalentTo(\n                            opNormalized.get(),",
        ),
    ] {
        replace_pinned_source(source_dir, "src/iso19111/crs.cpp", before, after)?;
    }
    let single_operation = "src/iso19111/operation/singleoperation.cpp";
    replace_pinned_source(
        source_dir,
        single_operation,
        "                return otherSO->_isEquivalentTo(this, criterion, dbContext);",
        r#"                auto conv = dynamic_cast<const Conversion *>(otherSO);
                if (!conv) return false;
                auto as1SP = conv->convertToOtherMethod(methodEPSGCode);
                return as1SP && _isEquivalentTo(as1SP.get(), criterion, dbContext);"#,
    )?;
    // Two 2SP definitions can move the false origin and compensate with
    // northing. The parallel pair must still agree (in either order): the
    // 1SP conversion alone is lossy enough to hide a changed parallel.
    replace_pinned_source(
        source_dir,
        single_operation,
        "        if (conv && otherConv) {\n            auto thisAs1SP = conv->convertToOtherMethod(",
        r#"        if (conv && otherConv) {
            const auto matches = [&](int lhs, int rhs) {
                return parameterValueMeasure(lhs)._isEquivalentTo(
                    otherSO->parameterValueMeasure(rhs), criterion);
            };
            const int first = EPSG_CODE_PARAMETER_LATITUDE_1ST_STD_PARALLEL;
            const int second = EPSG_CODE_PARAMETER_LATITUDE_2ND_STD_PARALLEL;
            const int lat = EPSG_CODE_PARAMETER_LATITUDE_FALSE_ORIGIN;
            const int north = EPSG_CODE_PARAMETER_NORTHING_FALSE_ORIGIN;
            if (matches(lat, lat) || matches(north, north) ||
                !((matches(first, first) && matches(second, second)) ||
                  (matches(first, second) && matches(second, first))))
                return false;
            auto thisAs1SP = conv->convertToOtherMethod("#,
    )?;
    // Preserve whole-turn azimuth aliases without a relative tolerance or
    // the rounding incurred by adding 360 to every angle before reduction.
    replace_pinned_source(
        source_dir,
        single_operation,
        r#"            const double a = std::fmod(parameterValue()->value().convertToUnit(
                                           common::UnitOfMeasure::DEGREE) +
                                           360.0,
                                       360.0);
            const double b =
                std::fmod(otherOPV->parameterValue()->value().convertToUnit(
                              common::UnitOfMeasure::DEGREE) +
                              360.0,
                          360.0);
            return std::fabs(a - b) <= 1e-10 * std::fabs(a);"#,
        r#"            const auto &degree = common::UnitOfMeasure::DEGREE;
            const double a = parameterValue()->value().convertToUnit(degree);
            const double b = otherOPV->parameterValue()->value().convertToUnit(degree);
            if (a == b) return false; // Non-wrapped measures already compared.
            const double x = std::remainder(a, 360.0);
            const double y = std::remainder(b, 360.0);
            return x == y || (std::fabs(x) == 180 && std::fabs(y) == 180);"#,
    )?;
    // Presence flags alone allow a second, conflicting false easting to
    // pass the UTM shortcut, bypassing normal parameter comparison.
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        "        if (bLatitudeNatOriginUTM && zone > 0 && bScaleFactorUTM &&",
        "        if (parameterValues().size() == 5 &&\n            bLatitudeNatOriginUTM && zone > 0 && bScaleFactorUTM &&",
    )?;

    // Parsed Cartesian axes can have independent scales; normalization must
    // preserve those axes instead of applying PROJ's new constructor default.
    replace_pinned_source(
        source_dir,
        "include/proj/coordinatesystem.hpp",
        "const CoordinateSystemAxisNNPtr &axis2, bool enforceSameUnit = true);",
        "const CoordinateSystemAxisNNPtr &axis2, bool enforceSameUnit = false);",
    )?;
    replace_pinned_source(
        source_dir,
        "include/proj/coordinatesystem.hpp",
        "const CoordinateSystemAxisNNPtr &axis3, bool enforceSameUnit = true);",
        "const CoordinateSystemAxisNNPtr &axis3, bool enforceSameUnit = false);",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/coordinatesystem.cpp",
        r#"    // For approximate comparison, only care about axis direction and unit.
    if (!(*(d->direction) == *(otherCSA->d->direction) &&
          d->unit._isEquivalentTo(otherCSA->d->unit, criterion))) {"#,
        r#"    const auto &m1 = meridian();
    const auto &m2 = otherCSA->meridian();
    if (bool(m1) != bool(m2) ||
        (m1 && !m1->longitude()._isEquivalentTo(m2->longitude(), criterion)))
        return false;
    // Direction and scale define the coordinate mapping.
    if (!(*(d->direction) == *(otherCSA->d->direction) &&
          d->unit._isEquivalentTo(otherCSA->d->unit, criterion))) {"#,
    )?;

    replace_pinned_source(
        source_dir,
        "src/iso19111/crs.cpp",
        r#"    if (&dir0 == &cs::AxisDirection::NORTH &&
        &dir1 == &cs::AxisDirection::EAST) {"#,
        r#"    if ((&dir0 == &cs::AxisDirection::NORTH || &dir0 == &cs::AxisDirection::SOUTH) &&
        (&dir1 == &cs::AxisDirection::EAST || &dir1 == &cs::AxisDirection::WEST)) {"#,
    )?;
    replace_pinned_source_section(
        source_dir,
        "src/iso19111/crs.cpp",
        "        const auto &unitHoriz = axisList[0]->unit();",
        "    if (axisList.size() == 3 && !formatter->omitZUnitConversion())",
        r#"        const auto &unit0 = axisList[0]->unit();
        const auto &unit1 = axisList[1]->unit();
        const auto outputToken = [formatter](const common::UnitOfMeasure &unit) {
            if (formatter->gometryDefaultAngularUnits() &&
                !formatter->getCRSExport()) {
                const double period =
                    gometry_proj_conventional_period(unit.conversionToSI());
                if (period > 0.0)
                    return std::string("gometry_ang_p_") +
                           internal::toString(period);
                return std::string("gometry_ang_f_") +
                       internal::toString(unit.conversionToSI());
            }
            const auto token = unit.exportToPROJString();
            return token.empty() ? internal::toString(unit.conversionToSI())
                                 : token;
        };
        const auto &direction0 = axisList[0]->direction();
        const bool latitudeFirst = &direction0 == &cs::AxisDirection::NORTH ||
                                   &direction0 == &cs::AxisDirection::SOUTH;
        const auto &longitudeUnit = latitudeFirst ? unit1 : unit0;
        const auto &latitudeUnit = latitudeFirst ? unit0 : unit1;
        const auto longitudeToken = outputToken(longitudeUnit);
        const auto latitudeToken = outputToken(latitudeUnit);
        if (longitudeToken == latitudeToken) {
            formatter->addParam("xy_out", longitudeToken);
        } else {
            formatter->addParam("x_out", longitudeToken);
            formatter->addParam("y_out", latitudeToken);
        }
    }
"#,
    )?;
    replace_pinned_source_section(
        source_dir,
        "src/iso19111/crs.cpp",
        "    const auto &unit = axisListIn[0]->unit();",
        "\n    if (!axisSpecFound &&",
        r#"    const auto &unit0 = axisListIn[0]->unit();
    const auto &unit1 = axisListIn[1]->unit();
    const auto *zUnit = axisListIn.size() == 3 ? &axisListIn[2]->unit() : nullptr;
    if (unit0.conversionToSI() != 1.0 || unit1.conversionToSI() != 1.0 ||
        (zUnit && zUnit->conversionToSI() != 1.0)) {
        if (formatter->getCRSExport()) {
            const auto token = unit0.exportToPROJString();
            if (token.empty()) formatter->addParam("to_meter", unit0.conversionToSI());
            else formatter->addParam("units", token);
        } else {
            formatter->addStep("unitconvert");
            formatter->addParam("xy_in", "m");
            if (unit0.conversionToSI() == unit1.conversionToSI()) {
                const auto token = unit0.exportToPROJString();
                if (token.empty()) formatter->addParam("xy_out", unit0.conversionToSI());
                else formatter->addParam("xy_out", token);
            } else {
                const auto &dir0 = axisListIn[0]->direction();
                const auto &dir1 = axisListIn[1]->direction();
                const bool swap = (&dir0 == &cs::AxisDirection::NORTH ||
                                   &dir0 == &cs::AxisDirection::SOUTH) &&
                                  (&dir1 == &cs::AxisDirection::EAST ||
                                   &dir1 == &cs::AxisDirection::WEST);
                formatter->addParam("x_out", (swap ? unit1 : unit0).conversionToSI());
                formatter->addParam("y_out", (swap ? unit0 : unit1).conversionToSI());
            }
            if (zUnit) {
                formatter->addParam("z_in", "m");
                formatter->addParam("z_out", zUnit->conversionToSI());
            }
        }
    } else if (formatter->getCRSExport() && !formatter->getLegacyCRSToCRSContext()) {
        formatter->addParam("units", "m");
    }
"#,
    )?;

    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        "        if (::fabs(valRad - valRefRad) < 1e-10) {",
        "        if (valRad == valRefRad) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        "        if (::fabs(a - a_iter) < 1e-10 * a_iter) {",
        "        if (a == a_iter) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        "                if (::fabs(b - b_iter) < 1e-10 * b_iter) {",
        "                if (b == b_iter) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        "                if (::fabs(rf - rf_iter) < 1e-10 * rf_iter) {",
        "                if (rf == rf_iter) {",
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/datum.cpp",
        r#"    // PROJ "clrk80" name is "Clarke 1880 mod.""#,
        "    if (!semiMajorAxis()._isEquivalentTo",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        r#"        if (l_primeMeridian->nameStr() != "Greenwich") {"#,
        "        if (l_primeMeridian->longitude().getSIValue() != 0.0) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/datum.cpp",
        r#"    if (l_primeMeridian->nameStr() != "Greenwich") {"#,
        "    if (l_primeMeridian->longitude().getSIValue() != 0.0) {",
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/datum.cpp",
        "    if (dbContext) {\n        if (!l_identifiers.empty()) {",
        "    std::string l_name(nameStr());\n    if (grf) {",
    )?;

    replace_pinned_source(
        source_dir,
        "src/iso19111/internal.cpp",
        "/******************************************************************************\n",
        "#include \"proj/internal/include_nlohmann_json.hpp\"\n/******************************************************************************\n",
    )?;
    // libc++ reports ERANGE as failbit even when decimal conversion returns a
    // representable subnormal. Keep that value while retaining syntax and
    // overflow rejection at the existing locale-independent parser.
    replace_pinned_source(
        source_dir,
        "src/iso19111/internal.cpp",
        r#"    double d;
    iss >> d;
    if (!iss.eof() || iss.fail()) {"#,
        r#"    double d = 0;
    iss >> d;
    if (!iss.eof() ||
        (iss.fail() && std::fpclassify(d) != FP_SUBNORMAL)) {"#,
    )?;
    // PROJ's bundled formatter preserves binary64 round trips without requiring
    // the floating-point std::to_chars symbols introduced in macOS 13.3.
    const ROUNDTRIP_DOUBLE_FORMAT: &str = r#"std::string toString(double val, int) {
    if (!std::isfinite(val)) {
        return std::string(std::signbit(val) ? "-" : "") +
               (std::isnan(val) ? "nan" : "inf");
    }
    char buffer[64];
    auto end = nlohmann::detail::to_chars(buffer, buffer + sizeof(buffer), val);
    // JSON marks integral doubles with ".0"; PROJ identity-step elimination
    // compares numeric tokens, so keep the shortest spelling.
    if (end - buffer >= 2 && end[-2] == '.' && end[-1] == '0')
        end -= 2;
    return std::string(buffer, end);
}"#;
    replace_pinned_source(
        source_dir,
        "src/iso19111/internal.cpp",
        r#"std::string toString(double val, int precision) {
    std::ostringstream buffer;
    buffer.imbue(std::locale::classic());
    buffer << std::setprecision(precision);
    buffer << val;
    auto str = buffer.str();
    if (precision == 15 && str.find("9999999999") != std::string::npos) {
        buffer.str("");
        buffer.clear();
        buffer << std::setprecision(14);
        buffer << val;
        return buffer.str();
    }
    return str;
}"#,
        ROUNDTRIP_DOUBLE_FORMAT,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/internal.cpp",
        r#"std::string toString(double val, int precision) {
    // use sqlite3 API that is slightly faster than std::ostringstream
    // with forcing the C locale. sqlite3_snprintf() emulates a C locale.
    constexpr int BUF_SIZE = 32;
    char szBuffer[BUF_SIZE];
    sqlite3_snprintf(BUF_SIZE, szBuffer, "%.*g", precision, val);
    if (precision == 15 && strstr(szBuffer, "9999999999")) {
        sqlite3_snprintf(BUF_SIZE, szBuffer, "%.14g", val);
    }
    return szBuffer;
}"#,
        ROUNDTRIP_DOUBLE_FORMAT,
    )?;

    // The legacy name-based Web Mercator repair discards an explicit WKT2
    // CONVERSION, even nonzero false eastings. Keep the legacy WKT1 route
    // until upstream limits this workaround to records without a conversion.
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        "    // WGS_1984_Web_Mercator: deprecated ESRI:102113\n    if (cartesianCS && (metadata::Identifier::isEquivalentName(",
        "    // WGS_1984_Web_Mercator: deprecated ESRI:102113\n    if (isNull(conversionNode) && cartesianCS && (metadata::Identifier::isEquivalentName(",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        r#"        constexpr double US_FOOT_CONV_FACTOR = 12.0 / 39.37;
        constexpr double REL_ERROR = 1e-10;
        // Fix common rounding errors
        if (std::fabs(convFactor - UnitOfMeasure::DEGREE.conversionToSI()) <
            REL_ERROR * convFactor) {
            convFactor = UnitOfMeasure::DEGREE.conversionToSI();
        } else if (std::fabs(convFactor - US_FOOT_CONV_FACTOR) <
                   REL_ERROR * convFactor) {
            convFactor = US_FOOT_CONV_FACTOR;
        }
"#,
        r#"        // WKT1/ESRI records carry rounded legacy unit factors. Normalize only
        // that parser dialect; authored WKT2 and PROJJSON factors remain exact.
        if (esriStyle_ && dbContext_ &&
            (ci_equal(unitName, "degree") || code == "9002" || code == "9003")) {
            constexpr double US_FOOT_CONV_FACTOR = 12.0 / 39.37;
            constexpr double REL_ERROR = 1e-10;
            if (std::fabs(convFactor - UnitOfMeasure::DEGREE.conversionToSI()) <
                REL_ERROR * convFactor) {
                convFactor = UnitOfMeasure::DEGREE.conversionToSI();
            } else if (std::fabs(convFactor - US_FOOT_CONV_FACTOR) <
                       REL_ERROR * convFactor) {
                convFactor = US_FOOT_CONV_FACTOR;
            }
        }
"#,
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/io.cpp",
        "        // Correct for GDAL WKT1 and WKT1-ESRI departure",
        "        auto &properties = buildProperties(node);",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        "                } else if (dbCRS) {",
        "                } else if (dbCRS && isNull(csNode) &&\n                           node->countChildrenOfName(WKTConstants::AXIS) == 0) {",
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/io.cpp",
        "        if (dbContext_ && memberJ.contains(\"id\")) {",
        "        if (!datumAdded) {",
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/io.cpp",
        "    if (std::abs(val * 10 - std::round(val * 10)) < precision) {",
        "    return normalizeSerializedString(internal::toString(val));",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/io.cpp",
        "static std::string formatToString(double val, double precision) {",
        "static std::string formatToString(double val, double) {",
    )?;

    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        r#"                } else if (param->unit_type ==
                           common::UnitOfMeasure::Type::ANGULAR) {
                    valueConverted =
                        value.convertToUnit(common::UnitOfMeasure::DEGREE);
                } else {"#,
        r#"                } else if (param->unit_type ==
                           common::UnitOfMeasure::Type::ANGULAR) {
                    valueConverted =
                        value.value() *
                        (value.unit().conversionToSI() /
                         common::UnitOfMeasure::DEGREE.conversionToSI());
                } else {"#,
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        r#"std::fabs(measure.value() -
                                  UTM_LATITUDE_OF_NATURAL_ORIGIN) < 1e-10"#,
        "measure.value() == UTM_LATITUDE_OF_NATURAL_ORIGIN",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        "std::abs(dfZone - std::round(dfZone)) < 1e-10",
        "measure.value() == 6.0 * std::round(dfZone) - 183.0",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        "std::fabs(measure.value() - UTM_SCALE_FACTOR) < 1e-10",
        "measure.value() == UTM_SCALE_FACTOR",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        r#"std::fabs(measure.value() -
                                      UTM_NORTH_FALSE_NORTHING) < 1e-10"#,
        "measure.value() == UTM_NORTH_FALSE_NORTHING",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/conversion.cpp",
        r#"std::fabs(measure.value() -
                                             UTM_SOUTH_FALSE_NORTHING) <
                                   1e-10"#,
        "measure.value() == UTM_SOUTH_FALSE_NORTHING",
    )?;

    remove_pinned_source_section(
        source_dir,
        "src/iso19111/operation/coordinateoperationfactory.cpp",
        "        std::map<std::pair<io::AuthorityFactory::ObjectType, std::string>,",
        "        // Normally there should be at most one element",
    )?;
    remove_pinned_source_section(
        source_dir,
        "src/iso19111/operation/coordinateoperationfactory.cpp",
        "            const std::pair<io::AuthorityFactory::ObjectType, std::string> key(",
        "            const auto &authFactoryName",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/coordinateoperationfactory.cpp",
        "            context.cacheNameToCRS[key] = ids;\n",
        "",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/coordinateoperationfactory.cpp",
        "        if (offset_pm.value() == 0 && !axisReversal2D && !axisReversal3D) {",
        "        if (offset_pm.value() == 0 && !axisReversal2D && !axisReversal3D &&\n            srcAxisList[0]->_isEquivalentTo(dstAxisList[0].get(), util::IComparable::Criterion::EQUIVALENT) &&\n            srcAxisList[1]->_isEquivalentTo(dstAxisList[1].get(), util::IComparable::Criterion::EQUIVALENT)) {",
    )?;
    replace_pinned_source(
        source_dir,
        "src/iso19111/operation/coordinateoperationfactory.cpp",
        "    if (sameDatum && (axisReversal2D || axisReversal3D)) {",
        "    if (sameDatum && (axisReversal2D || axisReversal3D) &&\n        offset_pm.value() == 0 &&\n        srcAxisList[0]->unit().conversionToSI() == dstAxisList[1]->unit().conversionToSI() &&\n        srcAxisList[1]->unit().conversionToSI() == dstAxisList[0]->unit().conversionToSI()) {",
    )?;
    replace_pinned_source_section(
        source_dir,
        "src/iso19111/operation/singleoperation.cpp",
        "    if (isAxisOrderReversal(methodEPSGCode)) {\n        formatter->addStep(\"axisswap\");\n        formatter->addParam(\"order\", \"2,1\");\n        auto sourceCRSGeog =",
        "\n        return true;\n    }\n\n    if (methodEPSGCode == EPSG_CODE_METHOD_GEOGRAPHIC_GEOCENTRIC)",
        "    if (isAxisOrderReversal(methodEPSGCode)) {\n        formatter->addStep(\"axisswap\");\n        formatter->addParam(\"order\", \"2,1\");",
    )?;

    // Upstream PROJ 9.8 (PR #4674) zeroes northing when cos(phi) rounds to 1;
    // this patch uses the equivalent atan2 form, which keeps the true northing
    // in that band and removes the acos conditioning step.
    replace_pinned_source_section(
        source_dir,
        "src/projections/tmerc.cpp",
        "    if (cosphi == 1.0) {",
        "\n    if (lp.phi < 0.)",
        "    xy.y = atan2(fabs(sin(lp.phi)), cosphi * cos(lp.lam));\n",
    )?;
    replace_pinned_source(
        source_dir,
        "src/projections/tmerc.cpp",
        "    h = cos(D);\n    lp.phi = asin(sqrt((1. - h * h) / (1. + g * g)));",
        "    h = cos(D);\n    lp.phi = atan2(fabs(sin(D)), hypot(g, h));",
    )?;

    replace_pinned_source(
        source_dir,
        "src/proj_json_streaming_writer.cpp",
        "/******************************************************************************\n",
        "#define FROM_PROJ_CPP\n#include <proj/internal/internal.hpp>\n/******************************************************************************\n",
    )?;
    replace_pinned_source_section(
        source_dir,
        "src/proj_json_streaming_writer.cpp",
        "    } else if (dfVal >= std::numeric_limits<int>::min() &&",
        "\n    }\n}",
        "    } else {\n        Print(internal::toString(dfVal, 17));",
    )?;
    grid::apply(source_dir)?;
    Ok(())
}
