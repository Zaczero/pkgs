//! Pinned source integration for request-scoped stage and grid lending.
//!
//! Each anchor belongs to the native executor or reader that maintains the
//! invariant. This runs after the build's source overrides and semantic edits;
//! constructor views describe those installed bodies, not discarded archive code.

use std::fs;
use std::path::Path;

use super::{replace_pinned_source, replace_pinned_source_section};

type PatchResult = Result<(), Box<dyn std::error::Error>>;

pub(super) fn apply(source: &Path) -> PatchResult {
    // Keep the existing inverse algorithm shared while giving pure numerical
    // loans its error value instead of a mutable/default PJ context.
    replace_pinned_source(
        source,
        "src/phi2.cpp",
        "double pj_sinhpsi2tanphi(PJ_CONTEXT *ctx, const double taup, const double e) {",
        "double gometry_proj_sinhpsi2tanphi(const double taup, const double e, int *error) noexcept {",
    )?;
    replace_pinned_source(
        source,
        "src/phi2.cpp",
        "    if (i == 0)\n        proj_context_errno_set(ctx, PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE);\n    return tau;\n}",
        r#"    if (i == 0)
        *error = PROJ_ERR_INVALID_OP_ILLEGAL_ARG_VALUE;
    return tau;
}

double pj_sinhpsi2tanphi(PJ_CONTEXT *ctx, const double taup, const double e) {
    int error = 0;
    const double tau = gometry_proj_sinhpsi2tanphi(taup, e, &error);
    if (error)
        proj_context_errno_set(ctx, error);
    return tau;
}"#,
    )?;
    replace_pinned_source(
        source,
        "src/projections/wink1.cpp",
        "#include \"proj_internal.h\"",
        "#include \"proj_internal.h\"\nconstexpr double gometry_winkel_one_x_scale = 0.5;\nconstexpr double gometry_winkel_one_inverse_x = 2.0;",
    )?;
    replace_pinned_source(
        source,
        "src/projections/wink1.cpp",
        ".5 * lp.lam *",
        "gometry_winkel_one_x_scale * lp.lam *",
    )?;
    replace_pinned_source(
        source,
        "src/projections/wink1.cpp",
        "2. * xy.x /",
        "gometry_winkel_one_inverse_x * xy.x /",
    )?;
    write_abi(source)?;
    replace_pinned_source(
        source,
        "src/proj_internal.h",
        "#include <cmath>",
        "#include <cmath>\n#include <cstdint>",
    )?;
    replace_pinned_source(
        source,
        "src/proj_internal.h",
        "    void *gometryMapObserver = nullptr;",
        "    void *gometryMapObserver = nullptr;\n    std::uint64_t gometryGridRevision = 0;",
    )?;
    replace_pinned_source(
        source,
        "src/proj_internal.h",
        "    bool isInstantiable() const;",
        "    bool isInstantiable() const;\n    // Pure cache view: never perform availability discovery here.\n    int gometry_cached_instantiability() const noexcept {\n        return isInstantiableCached;\n    }",
    )?;
    for file in [
        "src/grids.cpp",
        "src/transformations/gridshift.cpp",
        "src/transformations/hgridshift.cpp",
        "src/transformations/vgridshift.cpp",
        "src/transformations/xyzgridshift.cpp",
        "src/transformations/deformation.cpp",
    ] {
        replace_pinned_source(
            source,
            file,
            "#include \"proj_internal.h\"",
            "#include \"proj_internal.h\"\n#include \"gometry_proj_grid_support.hpp\"",
        )?;
    }
    for file in ["src/grids.cpp", "src/transformations/gridshift.cpp"] {
        replace_pinned_source(
            source,
            file,
            "#define REL_TOLERANCE_HGRIDSHIFT 1e-5",
            "#define REL_TOLERANCE_HGRIDSHIFT gometry_grid_relative_tolerance",
        )?;
    }
    replace_pinned_source(
        source,
        "src/pipeline.cpp",
        "#include \"proj_internal.h\"",
        "#include \"proj_internal.h\"\n#include \"gometry_proj_grid.h\"",
    )?;
    let pipeline = include_str!("9.9.0/gometry_proj_pipeline.inc");
    replace_pinned_source(
        source,
        "src/pipeline.cpp",
        "static void pipeline_forward_4d(PJ_COORD &point, PJ *P) {",
        &format!("{pipeline}\nstatic void pipeline_forward_4d(PJ_COORD &point, PJ *P) {{"),
    )?;
    // All invocation dimensions participate: internal Cartesian/datum paths
    // can invoke 2D/3D primitives while the outer operation is four-dimensional.
    for (file, direction) in [("src/fwd.cpp", "PJ_FWD"), ("src/inv.cpp", "PJ_INV")] {
        replace_pinned_source(
            source,
            file,
            "#include \"proj_internal.h\"",
            "#include \"proj_internal.h\"\n#include \"gometry_proj_grid.h\"",
        )?;
        let text = fs::read_to_string(source.join(file))?;
        let anchor = "    const int last_errno = P->ctx->last_errno;";
        if text.matches(anchor).count() != 3 {
            return Err(format!("expected three native invocation dimensions in {file}").into());
        }
        fs::write(source.join(file), text.replace(anchor, &format!(
            "    GometryProjStageScope gometry_scope(P, coo, {direction},\n        P->ctx->gometryMapObserver != nullptr);\n{anchor}"
        )))?;
        let comment = "    /* Call the highest dimensional converter available */";
        replace_pinned_source(
            source,
            file,
            comment,
            &format!(
                "    if (P->ctx->gometryMapObserver)\n        gometry_proj_observe_stage(P, coo, {direction}, 1);\n{comment}"
            ),
        )?;
        let text = fs::read_to_string(source.join(file))?;
        let anchor = "    /* Do the transformation, using the lowest dimensional transformer";
        if text.matches(anchor).count() != 2 {
            return Err(
                format!("expected two lower-dimensional native dispatches in {file}").into(),
            );
        }
        fs::write(source.join(file), text.replace(anchor, &format!(
            "    if (P->ctx->gometryMapObserver)\n        gometry_proj_observe_stage(P, coo, {direction}, 1);\n{anchor}"
        )))?;
        // Observe the converter's returned coordinates before error normalization
        // and finalization can scale, offset, wrap or replace them.
        let text = fs::read_to_string(source.join(file))?;
        let anchor = "    }\n    if (HUGE_VAL == coo.v[0])";
        if text.matches(anchor).count() != 3 {
            return Err(format!("expected three native kernel returns in {file}").into());
        }
        fs::write(source.join(file), text.replace(anchor, &format!(
            "    }}\n    if (P->ctx->gometryMapObserver)\n        gometry_proj_observe_stage(P, coo, {direction},\n                                   gometry_proj_kernel_output_event);\n    if (HUGE_VAL == coo.v[0])"
        )))?;
    }
    readers(source)?;
    generic(source)?;
    horizontal(source)?;
    vertical(source)?;
    three_sample_metadata(source)?;
    lookup_observations(source)?;
    replace_pinned_source(
        source,
        "src/projections/laea.cpp",
        "#define EPS10 1.e-10",
        "#define EPS10 1.e-10\nconstexpr double gometry_laea_polar_floor = 1e-15;",
    )?;
    replace_pinned_source(
        source,
        "src/projections/laea.cpp",
        "if (q >= 1e-15)",
        "if (q >= gometry_laea_polar_floor)",
    )?;
    replace_pinned_source(
        source,
        "src/projections/cea.cpp",
        "#define EPS 1e-10",
        "constexpr double gometry_cea_inverse_tolerance = 1e-10;\n#define EPS gometry_cea_inverse_tolerance",
    )?;
    replace_pinned_source(
        source,
        "src/latitudes.cpp",
        "double pj_authalic_lat_q(double sinphi, const PJ *P) {",
        "constexpr double gometry_authalic_spherical_threshold = 1e-7;\ndouble pj_authalic_lat_q(double sinphi, const PJ *P) {",
    )?;
    replace_pinned_source(
        source,
        "src/latitudes.cpp",
        "    constexpr double EPSILON = 1e-7;",
        "    constexpr double EPSILON = gometry_authalic_spherical_threshold;",
    )?;
    replace_pinned_source(
        source,
        "src/latitudes.cpp",
        "#define PROJ_AUTHALIC_SERIES_VALID(n) (fabs(n) < 0.01)",
        "constexpr double gometry_authalic_series_threshold = 0.01;\n#define PROJ_AUTHALIC_SERIES_VALID(n) (fabs(n) < gometry_authalic_series_threshold)",
    )?;
    replace_pinned_source(
        source,
        "src/projections/cc.cpp",
        "#define EPS10 1.e-10",
        "constexpr double gometry_cc_pole_tolerance = 1e-10;\n#define EPS10 gometry_cc_pole_tolerance",
    )?;
    for (file, before, after) in [
        (
            "src/projections/putp3.cpp",
            "#define C 0.79788456",
            "constexpr double gometry_putp3_scale = 0.79788456;\n#define C gometry_putp3_scale",
        ),
        (
            "src/projections/putp5.cpp",
            "#define C 1.01346",
            "constexpr double gometry_putp5_scale = 1.01346;\n#define C gometry_putp5_scale",
        ),
        (
            "src/projections/putp5.cpp",
            "#define D 1.2158542",
            "constexpr double gometry_putp5_quadratic_factor = 1.2158542;\n#define D gometry_putp5_quadratic_factor",
        ),
        (
            "src/projections/urmfps.cpp",
            "#define C_x 0.8773826753",
            "constexpr double gometry_urmaev_x_scale = 0.8773826753;\n#define C_x gometry_urmaev_x_scale",
        ),
        (
            "src/projections/wag2.cpp",
            "#define C_x 0.92483",
            "constexpr double gometry_wagner_sine_x_scale = 0.92483;\n#define C_x gometry_wagner_sine_x_scale",
        ),
        (
            "src/projections/wag2.cpp",
            "#define C_y 1.38725",
            "constexpr double gometry_wagner_sine_y_scale = 1.38725;\n#define C_y gometry_wagner_sine_y_scale",
        ),
        (
            "src/projections/wag2.cpp",
            "#define C_p1 0.88022",
            "constexpr double gometry_wagner_sine_amplitude = 0.88022;\n#define C_p1 gometry_wagner_sine_amplitude",
        ),
        (
            "src/projections/wag2.cpp",
            "#define C_p2 0.88550",
            "constexpr double gometry_wagner_sine_frequency = 0.88550;\n#define C_p2 gometry_wagner_sine_frequency",
        ),
    ] {
        replace_pinned_source(source, file, before, after)?;
    }
    replace_pinned_source(
        source,
        "src/projections/ortho.cpp",
        "#define EPS10 1.e-10",
        "constexpr double gometry_ortho_tolerance = 1e-10;\nconstexpr double gometry_ortho_inverse_rounding = 1e-15;\nconstexpr double gometry_ortho_inverse_domain_tolerance = 1e-11;\n#define EPS10 gometry_ortho_tolerance",
    )?;
    for (before, after) in [
        (
            "rh2 >= 1. - 1e-15",
            "rh2 >= 1. - gometry_ortho_inverse_rounding",
        ),
        (
            "if (SQ(xy.x) + SQ(xy.y * (P->a / P->b)) > 1 + 1e-11)",
            "if (SQ(xy.x) + SQ(xy.y * (P->a / P->b)) > 1 + gometry_ortho_inverse_domain_tolerance)",
        ),
        (
            "sinphi2 > 1 - 1e-11",
            "sinphi2 > 1 - gometry_ortho_inverse_domain_tolerance",
        ),
        (
            "fabs(sinlam) - 1 > -1e-15",
            "fabs(sinlam) - 1 > -gometry_ortho_inverse_rounding",
        ),
        (
            "if (SQ(xy.x) + SQ(xy_recentered.y) > 1 + 1e-11)",
            "if (SQ(xy.x) + SQ(xy_recentered.y) > 1 + gometry_ortho_inverse_domain_tolerance)",
        ),
    ] {
        replace_pinned_source(source, "src/projections/ortho.cpp", before, after)?;
    }
    for (file, owner) in [
        ("src/transformations/affine.cpp", "GOMETRY_AFFINE_OWNER"),
        ("src/conversions/axisswap.cpp", "GOMETRY_AXIS_OWNER"),
        ("src/conversions/unitconvert.cpp", "GOMETRY_UNITS_OWNER"),
        ("src/conversions/set.cpp", "GOMETRY_COORDINATE_SET_OWNER"),
        ("src/transformations/helmert.cpp", "GOMETRY_HELMERT_OWNER"),
        ("src/projections/latlong.cpp", "GOMETRY_LONGITUDE_OWNER"),
        ("src/projections/ob_tran.cpp", "GOMETRY_OBLIQUE_OWNER"),
        ("src/projections/lcc.cpp", "GOMETRY_LCC_OWNER"),
        ("src/projections/stere.cpp", "GOMETRY_POLAR_OWNER"),
        ("src/projections/laea.cpp", "GOMETRY_AZIMUTHAL_OWNER"),
        ("src/projections/eqc.cpp", "GOMETRY_CYLINDRICAL_OWNER"),
        ("src/projections/eqdc.cpp", "GOMETRY_MERIDIONAL_CONE_OWNER"),
        ("src/projections/sconics.cpp", "GOMETRY_SIMPLE_CONIC_OWNER"),
        ("src/projections/ortho.cpp", "GOMETRY_ORTHOGRAPHIC_OWNER"),
        ("src/projections/sterea.cpp", "GOMETRY_STEREA_OWNER"),
        ("src/gauss.cpp", "GOMETRY_GAUSS_OWNER"),
        (
            "src/projections/sts.cpp",
            "GOMETRY_TRIG_PSEUDOCYLINDRICAL_OWNER",
        ),
        ("src/aasincos.cpp", "GOMETRY_ASIN_OWNER"),
        ("src/projections/gn_sinu.cpp", "GOMETRY_SINUSOIDAL_OWNER"),
        ("src/projections/urmfps.cpp", "GOMETRY_URMAEV_OWNER"),
        ("src/projections/wag2.cpp", "GOMETRY_WAGNER_SINE_OWNER"),
        ("src/projections/putp3.cpp", "GOMETRY_PUTNINS_THREE_OWNER"),
        ("src/projections/putp5.cpp", "GOMETRY_PUTNINS_FIVE_OWNER"),
        ("src/projections/wink1.cpp", "GOMETRY_WINKEL_ONE_OWNER"),
        ("src/mlfn.cpp", "GOMETRY_MERIDIONAL_OWNER"),
        (
            "src/projections/eck3.cpp",
            "GOMETRY_PSEUDOCYLINDRICAL_OWNER",
        ),
        ("src/projections/eck1.cpp", "GOMETRY_ECKERT_ONE_OWNER"),
        ("src/projections/eck5.cpp", "GOMETRY_ECKERT_FIVE_OWNER"),
        ("src/projections/aea.cpp", "GOMETRY_EQUAL_AREA_CONE_OWNER"),
        (
            "src/projections/cea.cpp",
            "GOMETRY_EQUAL_AREA_CYLINDRICAL_OWNER",
        ),
        ("src/latitudes.cpp", "GOMETRY_AUTHALIC_OWNER"),
        (
            "src/projections/cc.cpp",
            "GOMETRY_CENTRAL_CYLINDRICAL_OWNER",
        ),
        (
            "src/projections/mill.cpp",
            "GOMETRY_MILLER_CYLINDRICAL_OWNER",
        ),
        ("src/projections/gall.cpp", "GOMETRY_GALL_CYLINDRICAL_OWNER"),
    ] {
        replace_pinned_source(
            source,
            file,
            "#include \"proj_internal.h\"",
            "#include \"proj_internal.h\"\n#include \"gometry_proj_grid.h\"",
        )?;
        append(
            source,
            file,
            &format!(
                "#define {owner}\n{}",
                include_str!("9.9.0/gometry_proj_prefix.inc")
            ),
        )?;
    }
    replace_pinned_source(
        source,
        "src/projections/moll.cpp",
        "#include \"proj_internal.h\"",
        "#include \"proj_internal.h\"\n#include \"gometry_proj_grid.h\"",
    )?;
    // Capture the solver controls before the native owner undefines them.
    replace_pinned_source(
        source,
        "src/projections/moll.cpp",
        "#undef MAX_ITER",
        &format!(
            "#define GOMETRY_MOLL_OWNER\n{}\n#undef MAX_ITER",
            include_str!("9.9.0/gometry_proj_prefix.inc")
        ),
    )?;
    replace_pinned_source(
        source,
        "src/transformations/xyzgridshift.cpp",
        "    for (int i = 0; i < 10; i++) {",
        "    for (int i = 0; i < gometry_xyz_grid_iterations; i++) {",
    )?;
    replace_pinned_source(
        source,
        "src/transformations/xyzgridshift.cpp",
        "        if (err < 1e-10) {",
        "        if (err < gometry_xyz_grid_squared_tolerance) {",
    )?;
    replace_pinned_source(
        source,
        "src/transformations/deformation.cpp",
        "#define TOL 1e-8",
        "#define TOL gometry_deformation_tolerance",
    )?;
    replace_pinned_source(
        source,
        "src/transformations/deformation.cpp",
        "#define MAX_ITERATIONS 10",
        "#define MAX_ITERATIONS gometry_deformation_iterations",
    )?;
    Ok(())
}

fn write_abi(source: &Path) -> PatchResult {
    fn scalar<'kind>(kind: &'kind str, structures: &[&str]) -> &'kind str {
        match kind {
            "c_int" => "int",
            "f64" => "double",
            "f32" => "float",
            "u32" => "uint32_t",
            "u64" => "uint64_t",
            "*constPJ" => "const PJ *",
            "*constc_char" => "const char *",
            "PJ_COORD" => "PJ_COORD",
            structure if structures.contains(&structure) => structure,
            _ => panic!("unhandled private grid ABI type: {kind}"),
        }
    }
    fn declaration(name: &str, kind: &str, structures: &[&str]) -> String {
        let kind = kind.split_whitespace().collect::<String>();
        if let Some(array) = kind.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let (element, length) = array.split_once(';').expect("fixed ABI array");
            format!("    {} {name}[{length}];\n", scalar(element, structures))
        } else {
            format!("    {} {name};\n", scalar(&kind, structures))
        }
    }
    let mut header = String::from(
        "// Generated from patches/proj/grid_abi.in.\n#pragma once\n#include \"proj.h\"\n#include <cstdint>\n",
    );
    macro_rules! grid_abi {
        (scalar_wrapper_kinds { $($rule:ident = $value:literal,)* }
         $($name:ident { $($field:ident: $kind:ty,)* })*) => {{
            header.push_str("namespace scalar_wrapper_kind {\n");
            $(header.push_str(concat!("constexpr int ", stringify!($rule), " = ", stringify!($value), ";\n"));)*
            header.push_str("}\n");
            let structures = &[$(stringify!($name)),*];
            $(
                header.push_str(concat!("struct ", stringify!($name), " {\n"));
                $(header.push_str(&declaration(stringify!($field), stringify!($kind), structures));)*
                header.push_str("};\n");
            )*
        }};
    }
    include!("grid_abi.in");
    fs::write(source.join("src/gometry_proj_grid_abi.h"), header)?;
    Ok(())
}

fn readers(source: &Path) -> PatchResult {
    let path = source.join("src/grids.hpp");
    let mut text = fs::read_to_string(&path)?;
    for kind in [
        "HorizontalShiftGrid",
        "VerticalShiftGrid",
        "GenericShiftGrid",
    ] {
        let anchor = format!("    std::vector<std::unique_ptr<{kind}>> m_children{{}};");
        let replacement = format!(
            "{anchor}\n\n  public:\n    const std::vector<std::unique_ptr<{kind}>> &gometry_children() const {{ return m_children; }}\n\n  protected:"
        );
        if text.matches(&anchor).count() != 1 {
            return Err(format!("non-unique {kind} child owner").into());
        }
        text = text.replacen(&anchor, &replacement, 1);
    }
    fs::write(path, text)?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "    // x = 0 is western-most column, y = 0 is southern-most line\n    PROJ_FOR_TEST virtual bool valueAt(int x, int y,\n                                       bool compensateNTConvention,",
        "    virtual bool gometry_support_value(int x, int y, bool nt, float &lon,\n                                         float &lat, unsigned &valid) const {\n        const bool ok = valueAt(x, y, nt, lon, lat);\n        valid = (std::isfinite(lon) ? 1U : 0U) | (std::isfinite(lat) ? 2U : 0U);\n        return ok;\n    }\n\n    // x = 0 is western-most column, y = 0 is southern-most line\n    PROJ_FOR_TEST virtual bool valueAt(int x, int y,\n                                       bool compensateNTConvention,",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "    virtual bool gometry_support_value(",
        "    virtual void gometry_support_bands(int (&bands)[3]) const {\n        bands[0] = 0; bands[1] = 1; bands[2] = -1;\n    }\n    virtual bool gometry_support_value(",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "    PROJ_FOR_TEST virtual bool isNodata(float /*val*/,",
        "    virtual int gometry_support_band() const { return 0; }\n    PROJ_FOR_TEST virtual bool isNodata(float /*val*/,",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "#include <memory>",
        "#include <memory>\n#include <cmath>",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    bool valueAt(int x, int y, bool, float &longShift,\n                 float &latShift) const override;",
        r#"    bool valueAt(int x, int y, bool, float &longShift,
                 float &latShift) const override;
    bool gometry_support_value(int x, int y, bool, float &lon, float &lat,
                                unsigned &valid) const override {
        float rawLon = 0, rawLat = 0;
        if (!m_grid->valueAt(m_idxLongShift, x, y, rawLon) ||
            !m_grid->valueAt(m_idxLatShift, x, y, rawLat))
            return false;
        valid = (!m_grid->isNodata(rawLon) ? 1U : 0U) |
                (!m_grid->isNodata(rawLat) ? 2U : 0U);
        lon = static_cast<float>(rawLon * m_convFactorToRadian);
        lat = static_cast<float>(rawLat * m_convFactorToRadian);
        if (!m_positiveEast) lon = -lon;
        return true;
    }
    void gometry_support_bands(int (&bands)[3]) const override {
        bands[0] = m_idxLongShift; bands[1] = m_idxLatShift; bands[2] = -1;
    }"#,
    )?;
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "bool GTiffHGrid::valueAt(int x, int y, bool, float &longShift,\n                         float &latShift) const {",
        "\nvoid GTiffHGrid::insertGrid(",
        r#"bool GTiffHGrid::valueAt(int x, int y, bool nt, float &longShift,
                         float &latShift) const {
    unsigned valid = 0;
    return gometry_support_value(x, y, nt, longShift, latShift, valid) &&
           valid == 3;
}
"#,
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    bool isNodata(float val, double /* multiplier */) const override {",
        "    int gometry_support_band() const override { return m_idxSample; }\n    bool isNodata(float val, double /* multiplier */) const override {",
    )?;
    // Revisions advance before objects are destroyed, for base and TIFF owners.
    let path = source.join("src/grids.cpp");
    let text = fs::read_to_string(&path)?;
    let mut changed = text.clone();
    for kind in [
        "HorizontalShiftGridSet",
        "VerticalShiftGridSet",
        "GenericShiftGridSet",
    ] {
        let anchor = format!("bool {kind}::reopen(PJ_CONTEXT *ctx) {{");
        if changed.matches(&anchor).count() != 1 {
            return Err(format!("non-unique {kind} reopen").into());
        }
        changed = changed.replacen(
            &anchor,
            &format!("{anchor}\n    ++ctx->gometryGridRevision;"),
            1,
        );
    }
    let anchor = "    bool reopen(PJ_CONTEXT *ctx) override {";
    if changed.matches(anchor).count() != 3 {
        return Err("expected three TIFF grid-set replacement owners".into());
    }
    changed = changed.replace(
        anchor,
        &format!("{anchor}\n        ++ctx->gometryGridRevision;"),
    );
    fs::write(path, changed)?;
    Ok(())
}

fn generic(source: &Path) -> PatchResult {
    let file = "src/transformations/gridshift.cpp";
    replace_pinned_source(
        source,
        file,
        "    bool checkGridTypes(PJ *P, bool &isProjectedCoord);",
        "    GridInfo *prepareGridInfo(PJ_CONTEXT *, const std::string &, const GenericShiftGrid *);\n    const GenericShiftGrid *selectMainGrid(const PJ_XYZ &, GenericShiftGridSet *&, std::string &) const;\n    bool reopenGrid(PJ *, GenericShiftGridSet *);\n    bool checkGridTypes(PJ *P, bool &isProjectedCoord);",
    )?;
    let path = source.join(file);
    let text = fs::read_to_string(&path)?;
    let start = text.find("    const bool isProjectedCoord = !grid->extentAndRes().isGeographic;\n    auto iterCache").ok_or("grid metadata preparation anchor")?;
    let end = start
        + text[start..]
            .find("    const int idxSampleX = gridInfo.idxSampleX;")
            .ok_or("grid metadata preparation end")?;
    let body = text[start..end]
        .replace("return val;", "return nullptr;")
        .replace(
            "    GridInfo &gridInfo = iterCache->second;",
            "    return &iterCache->second;",
        );
    let helper = format!(
        "GridInfo *gridshiftData::prepareGridInfo(PJ_CONTEXT *ctx,\n    const std::string &type, const GenericShiftGrid *grid) {{\n{body}}}\n\n"
    );
    let text = format!(
        "{}    auto info = prepareGridInfo(ctx, type, grid);\n    if (!info) return val;\n    GridInfo &gridInfo = *info;\n{}",
        &text[..start],
        &text[end..]
    );
    let anchor = "PJ_XYZ gridshiftData::grid_interpolate(";
    let index = text.find(anchor).ok_or("generic interpolation owner")?;
    fs::write(
        path,
        format!("{}{helper}{}", &text[..index], &text[index..]),
    )?;
    replace_pinned_source_section(
        source,
        file,
        "    IXY indxy;\n    const auto &extent",
        "\n    bool nodataFound = false;",
        r#"    const auto &extent = grid->extentAndRes();
    GometryGridStencil support;
    if (!gometry_grid_stencil((xy.x - extent.west) / extent.resX,
                              (xy.y - extent.south) / extent.resY,
                              grid->width(), grid->height(), support))
        return val;
    IXY indxy{support.x, support.y};
    PJ_XY frct{support.fx, support.fy};
"#,
    )?;
    replace_pinned_source_section(
        source,
        file,
        "        if ((frct.x <= 0.5 && indxy.x > 0)",
        "\n        // Port of qterp()",
        r#"        support.biquadratic(grid->width(), grid->height());
        indxy = IXY{support.x, support.y};
        frct = PJ_XY{support.fx, support.fy};
"#,
    )?;
    let text = fs::read_to_string(source.join(file))?;
    let anchor = "shouldRetry = gridset->reopen(ctx);";
    if text.matches(anchor).count() != 2 {
        return Err("expected both generic reader replacement paths".into());
    }
    fs::write(
        source.join(file),
        text.replace(anchor, "shouldRetry = reopenGrid(P, gridset);"),
    )?;
    replace_pinned_source(
        source,
        file,
        "PJ_XYZ grid_apply_internal(PJ_CONTEXT *ctx, const std::string &type,",
        "PJ_XYZ grid_apply_internal(PJ *P, const std::string &type,",
    )?;
    replace_pinned_source(
        source,
        file,
        "PJ_XYZ gridshiftData::grid_apply_internal(\n    PJ_CONTEXT *ctx,",
        "PJ_XYZ gridshiftData::grid_apply_internal(\n    PJ *P,",
    )?;
    replace_pinned_source(
        source,
        file,
        "    shouldRetry = false;\n    if (in.x == HUGE_VAL)",
        "    PJ_CONTEXT *ctx = P->ctx;\n    shouldRetry = false;\n    if (in.x == HUGE_VAL)",
    )?;
    replace_pinned_source(
        source,
        file,
        "            P->ctx, type, !(m_bHasGeographic3DOffset || m_bHasHorizontalOffset),",
        "            P, type, !(m_bHasGeographic3DOffset || m_bHasHorizontalOffset),",
    )?;
    replace_pinned_source(
        source,
        file,
        "            out = grid_apply_internal(P->ctx, m_auxGridType, true, xyz,",
        "            out = grid_apply_internal(P, m_auxGridType, true, xyz,",
    )?;
    replace_pinned_source(
        source,
        file,
        "bool gridshiftData::checkGridTypes(PJ *P, bool &isProjectedCoord) {",
        r#"bool gridshiftData::checkGridTypes(PJ *P, bool &isProjectedCoord) {
    // Only file-derived state is rebuilt. Explicit interpolation and Z policy
    // remain attached to the operation across native resource replacement.
    m_bHasHorizontalOffset = m_bHasGeographic3DOffset = false;
    m_bHasEllipsoidalHeightOffset = m_bHasVerticalToVertical = false;
    m_bHasGeographicToVertical = m_mainGridTypeIsGeographic3DOffset = false;
    m_mainGridType.clear();
    m_auxGridType.clear();
    m_offsetX = m_offsetY = 0;"#,
    )?;
    replace_pinned_source(
        source,
        file,
        "PJ_XYZ gridshiftData::apply(PJ *P, PJ_DIRECTION direction, PJ_XYZ xyz) {",
        r#"bool gridshiftData::reopenGrid(PJ *P, GenericShiftGridSet *set) {
    m_cacheGridInfo.clear();
    if (!set->reopen(P->ctx)) {
        m_error_code_in_defer_grid_opening = PROJ_ERR_INVALID_OP_FILE_NOT_FOUND_OR_INVALID;
        return false;
    }
    bool projected;
    if (checkGridTypes(P, projected)) return true;
    m_error_code_in_defer_grid_opening = proj_errno(P);
    if (!m_error_code_in_defer_grid_opening)
        m_error_code_in_defer_grid_opening = PROJ_ERR_INVALID_OP_FILE_NOT_FOUND_OR_INVALID;
    return false;
}

const GenericShiftGrid *gridshiftData::selectMainGrid(
    const PJ_XYZ &xyz, GenericShiftGridSet *&set, std::string &type) const {
    type = m_mainGridType;
    auto grid = findGrid(type, xyz, set);
    if (!grid && m_mainGridTypeIsGeographic3DOffset && m_bHasHorizontalOffset) {
        type = sHORIZONTAL_OFFSET;
        grid = findGrid(type, xyz, set);
    }
    return grid;
}

PJ_XYZ gridshiftData::apply(PJ *P, PJ_DIRECTION direction, PJ_XYZ xyz) {"#,
    )?;
    replace_pinned_source(
        source,
        file,
        "    std::string &type = m_mainGridType;",
        "    std::string type;",
    )?;
    replace_pinned_source_section(
        source,
        file,
        "        const GenericShiftGrid *grid = findGrid(type, xyz, gridset);",
        "\n        if (grid->isNullGrid()) {\n            out = xyz;",
        r#"        const GenericShiftGrid *grid = selectMainGrid(xyz, gridset, type);
        if (!grid) {
            proj_context_errno_set(P->ctx, PROJ_ERR_COORD_TRANSFM_OUTSIDE_GRID);
            return out;
        }
        bFoundGeog3DOffset = type == "GEOGRAPHIC_3D_OFFSET";
"#,
    )?;
    append(
        source,
        file,
        include_str!("9.9.0/gometry_proj_gridshift.inc"),
    )?;
    Ok(())
}

fn horizontal(source: &Path) -> PatchResult {
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "    ILP indx;\n    int in;",
        "\n    float f00Long = 0",
        r#"    ILP indx;
    const auto &extent = grid->extentAndRes();
    GometryGridStencil support;
    val.lam = val.phi = HUGE_VAL;
    if (!gometry_grid_stencil(t.lam / extent.resX, t.phi / extent.resY,
                              grid->width(), grid->height(), support))
        return val;
    indx.lam = support.x;
    indx.phi = support.y;
    frct.lam = support.fx;
    frct.phi = support.fy;
"#,
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    const double epsilon =\n        (extent->resX + extent->resY) * REL_TOLERANCE_HGRIDSHIFT;\n    tb.lam -= extent->west;",
        "    double epsilon =\n        (extent->resX + extent->resY) * REL_TOLERANCE_HGRIDSHIFT;\n    tb.lam -= extent->west;",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    do {\n        del = pj_hgrid_interpolate(t, grid, true);",
        r#"    do {
        const PJ_LP location{t.lam + extent->west, t.phi + extent->south};
        auto selectedSet = gridset;
        const auto selected = findGrid(grids, location, selectedSet);
        if (selected && selected != grid && !selected->isNullGrid()) {
            const auto *previous = extent;
            grid = selected;
            gridset = selectedSet;
            extent = &grid->extentAndRes();
            epsilon = (extent->resX + extent->resY) * REL_TOLERANCE_HGRIDSHIFT;
            t.lam = location.lam - extent->west;
            t.phi = location.phi - extent->south;
            if (t.lam + epsilon < 0) t.lam += 2 * M_PI;
            else if (t.lam - epsilon > extent->east - extent->west)
                t.lam -= 2 * M_PI;
            tb.lam += previous->west - extent->west +
                      (t.lam + extent->west - location.lam);
            tb.phi += previous->south - extent->south;
        }
        del = pj_hgrid_interpolate(t, grid, true);"#,
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "            grid = newGrid;\n            extent = &(grid->extentAndRes());",
        "            grid = newGrid;\n            extent = &(grid->extentAndRes());\n            epsilon = (extent->resX + extent->resY) * REL_TOLERANCE_HGRIDSHIFT;",
    )?;
    append(
        source,
        "src/transformations/hgridshift.cpp",
        include_str!("9.9.0/gometry_proj_hgridshift.inc"),
    )?;
    append(
        source,
        "src/grids.cpp",
        "void gometry_proj_hgrid_inverse_rule(int &iterations, double &tolerance) noexcept {\n    iterations = MAX_ITERATIONS;\n    tolerance = TOL;\n}",
    )?;
    Ok(())
}

fn vertical(source: &Path) -> PatchResult {
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "    int grid_ix = static_cast<int>(lround(floor(grid_x)));",
        "\n    float value_a = 0;",
        r#"    GometryGridStencil support;
    if (!gometry_vertical_stencil(grid_x, grid_y, grid->width(), grid->height(),
                                  extent.fullWorldLongitude(), support)) {
        proj_context_errno_set(ctx, PROJ_ERR_COORD_TRANSFM_OUTSIDE_GRID);
        return HUGE_VAL;
    }
    const int grid_ix = support.x, grid_iy = support.y;
    const int grid_ix2 = support.x2, grid_iy2 = support.y2;
    grid_x = support.fx;
    grid_y = support.fy;
"#,
    )?;
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "    /* Interpolation of a location within the grid */\n    double grid_x",
        "    GometryGridStencil support;\n    if (!gometry_vertical_stencil",
        "    double grid_x, grid_y;\n    gometry_vertical_coordinates(input.lam, input.phi, extent, grid->width(), grid_x, grid_y);\n",
    )?;
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "    int ix = static_cast<int>(grid_x);",
        "\n    float dx1 = 0.0f",
        r#"    GometryGridStencil support;
    gometry_three_sample_stencil(grid_x, grid_y, grid->width(), grid->height(), support);
    const int ix = support.x, iy = support.y;
    const int ix2 = support.x2, iy2 = support.y2;
"#,
    )?;
    replace_pinned_source_section(
        source,
        "src/grids.cpp",
        "    double grid_x = (lp.lam - extent.west) * extent.invResX;",
        "    GometryGridStencil support;\n    gometry_three_sample_stencil",
        "    double grid_x, grid_y;\n    gometry_three_sample_coordinates(lp.lam, lp.phi, extent, grid_x, grid_y);\n",
    )?;
    append(
        source,
        "src/transformations/vgridshift.cpp",
        include_str!("9.9.0/gometry_proj_vgridshift.inc"),
    )?;
    append(
        source,
        "src/transformations/xyzgridshift.cpp",
        include_str!("9.9.0/gometry_proj_xyzgridshift.inc"),
    )?;
    append(
        source,
        "src/transformations/deformation.cpp",
        include_str!("9.9.0/gometry_proj_deformation.inc"),
    )?;
    Ok(())
}

fn append(source: &Path, file: &str, body: &str) -> PatchResult {
    let path = source.join(file);
    let text = fs::read_to_string(&path)?;
    fs::write(path, format!("{text}\n{body}\n"))?;
    Ok(())
}

fn three_sample_metadata(source: &Path) -> PatchResult {
    for (file, function, helper, names) in [
        (
            "src/transformations/xyzgridshift.cpp",
            "get_grid_values",
            "gometry_xyz_samples",
            ["sampleX", "sampleY", "sampleZ"],
        ),
        (
            "src/transformations/deformation.cpp",
            "pj_deformation_get_grid_values",
            "gometry_velocity_samples",
            ["sampleE", "sampleN", "sampleU"],
        ),
    ] {
        let path = source.join(file);
        let text = fs::read_to_string(&path)?;
        let start = text
            .find("    const auto samplesPerPixel = grid->samplesPerPixel();")
            .ok_or("three-channel metadata owner")?;
        let end = start
            + text[start..]
                .find("    bool must_retry = false;")
                .ok_or("three-channel metadata end")?;
        let mut body = text[start..end].to_owned();
        for (index, name) in names.iter().enumerate() {
            body = body.replace(
                &format!("int {name} = {index};"),
                &format!("{name} = {index};"),
            );
        }
        let [x, y, z] = names;
        let metadata = format!(
            "static bool {helper}(PJ *P, const GenericShiftGrid *grid,\n    int &{x}, int &{y}, int &{z}) {{\n{body}    return true;\n}}\n\n"
        );
        let replaced = format!(
            "{}    int {x}, {y}, {z};\n    if (!{helper}(P, grid, {x}, {y}, {z})) return false;\n{}",
            &text[..start],
            &text[end..]
        );
        let marker = format!("static bool {function}(");
        let index = replaced
            .find(&marker)
            .ok_or("three-channel owning function")?;
        fs::write(
            path,
            format!("{}{metadata}{}", &replaced[..index], &replaced[index..]),
        )?;
    }
    Ok(())
}

fn lookup_observations(source: &Path) -> PatchResult {
    let file = "src/transformations/gridshift.cpp";
    replace_pinned_source(
        source,
        file,
        "                            bool &biquadraticInterpolationOut);",
        "                            bool &biquadraticInterpolationOut, int iteration = 0);",
    )?;
    replace_pinned_source(
        source,
        file,
        "                                       bool &biquadraticInterpolationOut) {",
        "                                       bool &biquadraticInterpolationOut, int iteration) {",
    )?;
    replace_pinned_source(
        source,
        file,
        "    PJ_XYZ val;\n\n    val.x = val.y = HUGE_VAL;",
        "    gometry_proj_observe_lookup(ctx, xy.x, xy.y,\n        !m_auxGridType.empty() && type == m_auxGridType ? 1 : 0, iteration);\n    PJ_XYZ val;\n\n    val.x = val.y = HUGE_VAL;",
    )?;
    replace_pinned_source(
        source,
        file,
        "            shift = grid_interpolate(ctx, type, guess, grid,\n                                     biquadraticInterpolationOut);",
        "            shift = grid_interpolate(ctx, type, guess, grid,\n                                     biquadraticInterpolationOut, MAX_ITERATIONS - i + 1);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    t = pj_hgrid_interpolate(tb, grid, true);",
        "    gometry_proj_observe_lookup(ctx, tb.lam + extent->west,\n        tb.phi + extent->south, 0, 0);\n    t = pj_hgrid_interpolate(tb, grid, true);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "        del = pj_hgrid_interpolate(t, grid, true);",
        "        gometry_proj_observe_lookup(ctx, t.lam + extent->west,\n            t.phi + extent->south, 0, MAX_ITERATIONS - i + 1);\n        del = pj_hgrid_interpolate(t, grid, true);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    out = pj_hgrid_interpolate(lp, grid, false);",
        "    gometry_proj_observe_lookup(P->ctx, lp.lam + extent.west,\n        lp.phi + extent.south, 2, iteration);\n    out = pj_hgrid_interpolate(lp, grid, false);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    gometry_vertical_coordinates(input.lam, input.phi, extent, grid->width(), grid_x, grid_y);",
        "    gometry_vertical_coordinates(input.lam, input.phi, extent, grid->width(), grid_x, grid_y);\n    gometry_proj_observe_lookup(ctx, extent.west + grid_x * extent.resX,\n        input.phi, phase, iteration);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "PJ_LP pj_hgrid_value(PJ *P, const ListOfHGrids &grids, PJ_LP lp);",
        "PJ_LP pj_hgrid_value(PJ *P, const ListOfHGrids &grids, PJ_LP lp, int iteration = 0);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "PJ_LP pj_hgrid_value(PJ *P, const ListOfHGrids &grids, PJ_LP lp) {",
        "PJ_LP pj_hgrid_value(PJ *P, const ListOfHGrids &grids, PJ_LP lp, int iteration) {",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "            return pj_hgrid_value(P, grids, lp);",
        "            return pj_hgrid_value(P, grids, lp, iteration);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "                      double vmultiplier);",
        "                      double vmultiplier, int phase = 0, int iteration = 0);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "                               const PJ_LP &input, const double vmultiplier) {",
        "                               const PJ_LP &input, const double vmultiplier, int phase, int iteration) {",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "            return read_vgrid_value(ctx, grids, input, vmultiplier);",
        "            return read_vgrid_value(ctx, grids, input, vmultiplier, phase, iteration);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "                      double vmultiplier) {",
        "                      double vmultiplier, int phase, int iteration) {",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    value = read_vgrid_value(P->ctx, grids, lp, vmultiplier);",
        "    value = read_vgrid_value(P->ctx, grids, lp, vmultiplier, phase, iteration);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    gometry_three_sample_coordinates(lp.lam, lp.phi, extent, grid_x, grid_y);",
        "    gometry_three_sample_coordinates(lp.lam, lp.phi, extent, grid_x, grid_y);\n    gometry_proj_observe_lookup(ctx, extent.west + grid_x * extent.resX,\n        lp.phi, 0, iteration);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.hpp",
        "    int idx2, int idx3, double &v1, double &v2, double &v3, bool &must_retry);",
        "    int idx2, int idx3, double &v1, double &v2, double &v3, bool &must_retry, int iteration = 0);",
    )?;
    replace_pinned_source(
        source,
        "src/grids.cpp",
        "    int idx2, int idx3, double &v1, double &v2, double &v3, bool &must_retry) {",
        "    int idx2, int idx3, double &v1, double &v2, double &v3, bool &must_retry, int iteration) {",
    )?;
    let xyz = "src/transformations/xyzgridshift.cpp";
    replace_pinned_source(
        source,
        xyz,
        "                            double &dx, double &dy, double &dz) {",
        "                            double &dx, double &dy, double &dz, int iteration = 0) {",
    )?;
    replace_pinned_source(
        source,
        xyz,
        "                                                 must_retry)) {",
        "                                                 must_retry, iteration)) {",
    )?;
    replace_pinned_source(
        source,
        xyz,
        "            return get_grid_values(P, Q, lp, dx, dy, dz);",
        "            return get_grid_values(P, Q, lp, dx, dy, dz, iteration);",
    )?;
    replace_pinned_source(
        source,
        xyz,
        "        if (!get_grid_values(P, Q, geodetic.lp, dx, dy, dz)) {",
        "        if (!get_grid_values(P, Q, geodetic.lp, dx, dy, dz, i + 1)) {",
    )?;
    let deformation = "src/transformations/deformation.cpp";
    replace_pinned_source(
        source,
        deformation,
        "                                           double &vy, double &vz) {",
        "                                           double &vy, double &vz, int iteration = 0) {",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "                                                 must_retry)) {",
        "                                                 must_retry, iteration)) {",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "            return pj_deformation_get_grid_values(P, Q, lp, vx, vy, vz);",
        "            return pj_deformation_get_grid_values(P, Q, lp, vx, vy, vz, iteration);",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "static PJ_XYZ pj_deformation_get_grid_shift(PJ *P, const PJ_XYZ &cartesian) {",
        "static PJ_XYZ pj_deformation_get_grid_shift(PJ *P, const PJ_XYZ &cartesian, int iteration = 0) {",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "        if (!pj_deformation_get_grid_values(P, Q, geodetic.lp, vx, vy, vz)) {",
        "        if (!pj_deformation_get_grid_values(P, Q, geodetic.lp, vx, vy, vz, iteration)) {",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "        delta = pj_deformation_get_grid_shift(P, out);",
        "        delta = pj_deformation_get_grid_shift(P, out, MAX_ITERATIONS - i + 1);",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "        shift.lp = pj_hgrid_value(P, Q->hgrids, geodetic.lp);",
        "        shift.lp = pj_hgrid_value(P, Q->hgrids, geodetic.lp, iteration);",
    )?;
    replace_pinned_source(
        source,
        deformation,
        "        shift.enu.u = pj_vgrid_value(P, Q->vgrids, geodetic.lp, 1.0);",
        "        shift.enu.u = pj_vgrid_value(P, Q->vgrids, geodetic.lp, 1.0, 3, iteration);",
    )?;
    Ok(())
}
