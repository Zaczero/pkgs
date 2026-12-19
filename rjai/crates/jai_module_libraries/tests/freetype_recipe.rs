//! FreeType recipe inputs and layout oracle coverage, without executing the generator.

use std::collections::BTreeSet;

#[test]
fn freetype_source_input_covers_the_adopted_header_families() {
    let includes = include_str!("../../../modules/freetype/headers.h")
        .lines()
        .map(|line| {
            line.strip_prefix("#include <freetype/")
                .and_then(|value| value.strip_suffix('>'))
                .expect("literal public header include")
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        includes,
        BTreeSet::from([
            "freetype.h",
            "tttables.h",
            "ftlcdfil.h",
            "ftmodapi.h",
            "ftoutln.h",
            "ftbitmap.h",
            "ftglyph.h",
            "ftmm.h",
            "ftcolor.h",
        ])
    );
}

#[test]
fn freetype_carrier_requests_are_unique_upstream_expression_names() {
    let requests = include_str!("../../../modules/freetype/constants.def")
        .lines()
        .map(|line| {
            line.strip_prefix("JAI_FT_CONSTANT(")
                .and_then(|value| value.strip_suffix(')'))
                .expect("one upstream expression per carrier")
        })
        .collect::<Vec<_>>();
    let unique = requests.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(unique.len(), requests.len(), "duplicate constant input");
    assert!(!unique.is_empty(), "empty carrier input");
    let header_macros = [
        include_str!("../../../vendor/freetype/include/freetype/freetype.h"),
        include_str!("../../../vendor/freetype/include/freetype/ftparams.h"),
        include_str!("../../../vendor/freetype/include/freetype/ftimage.h"),
        include_str!("../../../vendor/freetype/include/freetype/ftmodapi.h"),
        include_str!("../../../vendor/freetype/include/freetype/ftmm.h"),
        include_str!("../../../vendor/freetype/include/freetype/ftcolor.h"),
        include_str!("../../../vendor/freetype/include/freetype/config/ftstdlib.h"),
        include_str!("../../../vendor/freetype/include/freetype/config/integer-types.h"),
    ]
    .into_iter()
    .flat_map(str::lines)
    .filter_map(|line| line.trim_start().strip_prefix("#define"))
    .filter_map(|line| line.split_whitespace().next())
    .map(|name| name.split('(').next().unwrap())
    .collect::<BTreeSet<_>>();
    for request in unique {
        assert!(
            header_macros.contains(request),
            "carrier has no upstream expression: {request}"
        );
    }
}

#[test]
fn freetype_layout_oracle_names_every_colr_paint_union_arm() {
    let layout = include_str!("../../../modules/freetype/tests/layout.def");
    // FreeType 2.14.3 ftcolor.h FT_COLR_Paint.u, including the scale arm which
    // is absent from that header's descriptive comment.
    for arm in [
        "colr_layers",
        "glyph",
        "solid",
        "linear_gradient",
        "radial_gradient",
        "sweep_gradient",
        "transform",
        "translate",
        "scale",
        "rotate",
        "skew",
        "composite",
        "colr_glyph",
    ] {
        assert!(
            layout.contains(&format!("JAI_FT_FIELD(FT_COLR_Paint, u.{arm})")),
            "missing COLR paint union oracle arm {arm}"
        );
    }
    assert!(layout.contains("JAI_FT_FIELD(FT_Matrix, xx)"));
    assert!(layout.contains("JAI_FT_FIELD(TT_Header, Created)"));
    assert!(layout.contains("JAI_FT_FIELD(TT_OS2, panose)"));
}
