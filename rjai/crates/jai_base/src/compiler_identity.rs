pub const COMPILER_NAME: &str = "RJAI";
pub const COMPILER_VERSION: (i64, i64, i64) = include!(concat!(env!("OUT_DIR"), "/version.rs"));
pub const COMPILER_BUILD_DATE_UTC: &str = env!("RJAI_BUILD_DATE_UTC");

pub fn compiler_version_number() -> String {
    let (major, minor, micro) = COMPILER_VERSION;
    format!("{major}.{minor}.{micro}")
}

pub fn compiler_version_label() -> String {
    format!("{COMPILER_NAME} {}", compiler_version_number())
}

pub fn compiler_build_description() -> String {
    format!(
        "{}, built on {COMPILER_BUILD_DATE_UTC}",
        compiler_version_label()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiler_build_description_uses_one_numeric_version_and_embedded_date() {
        assert_eq!(compiler_version_number(), "1.0.0");
        assert_eq!(compiler_version_label(), "RJAI 1.0.0");
        assert_eq!(
            compiler_build_description(),
            format!("RJAI 1.0.0, built on {COMPILER_BUILD_DATE_UTC}")
        );
        assert!(COMPILER_BUILD_DATE_UTC.contains(' '));
    }
}
