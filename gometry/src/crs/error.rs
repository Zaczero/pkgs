//! The CRS error kind. Variants carry their fields directly — the crate-wide
//! [`Error`](crate::error::Error) boxes the whole kind, so nothing here needs
//! per-variant payload boxing. Constructors return [`Error`] so call sites
//! build the boxed crate error in one step.

use thiserror::Error;

use crate::error::{CrsReason, Error as CrateError, ErrorKind};

#[derive(Debug, Error)]
pub enum CrsError {
    #[error("cannot create CRS {crs:?}: {message}")]
    Create {
        crs: Box<str>,
        message: Box<str>,
        reason: CrsReason,
    },
    #[error("{0}")]
    InvalidDefinition(Box<str>),
    #[error("transform requires a coordinate epoch; pass epoch= or source_epoch=")]
    MissingEpoch,
    #[error("cannot export CRS {crs:?} as {format}: {message}")]
    Export {
        crs: Box<str>,
        format: &'static str,
        message: Box<str>,
    },
    #[error("cannot identify CRS {crs:?}: {message}")]
    Identify { crs: Box<str>, message: Box<str> },
    #[error("cannot create CRS transform {from:?} -> {to:?}: {message}")]
    TransformCreate {
        from: Box<str>,
        to: Box<str>,
        reason: CrsReason,
        message: Box<str>,
    },
    #[error("CRS transform {from:?} -> {to:?} failed: {message}")]
    Transform {
        from: Box<str>,
        to: Box<str>,
        reason: CrsReason,
        message: Box<str>,
    },
    #[error("cannot choose UTM CRS for an empty geometry")]
    EmptyGeometry,
    #[error("3D metric requires consistent linear axis units on CRS {crs:?}: {message}")]
    VerticalUnits { crs: Box<str>, message: Box<str> },
    #[error("planar metric requires linear axis units on CRS {crs:?}: {message}")]
    MetricUnits { crs: Box<str>, message: Box<str> },
    #[error("geodesic metric requires degree angular axis units on CRS {crs:?}: {message}")]
    GeodesicUnits { crs: Box<str>, message: Box<str> },
    #[error("certified geodesic exponent range overflowed")]
    GeodesicExponentOverflow,
    #[error("{0}")]
    Message(Box<str>),
}

impl CrsError {
    pub(super) fn invalid_definition(crs: &str, message: Box<str>) -> CrateError {
        Self::Create {
            crs: crs.into(),
            message,
            reason: CrsReason::InvalidCrs,
        }
        .into()
    }

    pub(super) fn operation_unavailable(from: &str, to: &str, message: String) -> CrateError {
        Self::TransformCreate {
            from: from.into(),
            to: to.into(),
            message: message.into(),
            reason: CrsReason::OperationUnavailable,
        }
        .into()
    }

    pub(crate) fn wrap_transform(from: &str, to: &str, error: CrateError) -> CrateError {
        Self::wrap_transform_with_diagnostic(from, to, error, None)
    }

    pub(super) fn wrap_transform_with_diagnostic(
        from: &str,
        to: &str,
        error: CrateError,
        diagnostic: Option<&str>,
    ) -> CrateError {
        preserve_resource_error(error, |error| {
            let message = match diagnostic {
                Some(detail) if !detail.is_empty() => format!("{error}; {detail}"),
                _ => error.to_string(),
            };
            Self::Transform {
                from: from.into(),
                to: to.into(),
                message: message.into(),
                reason: error.crs_reason(),
            }
            .into()
        })
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn invalid(message: impl Into<Box<str>>) -> CrateError {
        Self::message(message)
    }

    /// A pre-formatted, self-contained message (token rejections, domain
    /// violations) surfaced verbatim — no `invalid CRS` envelope.
    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn message(message: impl Into<Box<str>>) -> CrateError {
        Self::Message(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn crs_create(crs: impl Into<Box<str>>, message: impl Into<Box<str>>) -> CrateError {
        Self::Create {
            reason: CrsReason::Other,
            crs: crs.into(),
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn export(
        crs: impl Into<Box<str>>,
        format: &'static str,
        message: impl Into<Box<str>>,
    ) -> CrateError {
        Self::Export {
            crs: crs.into(),
            format,
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn identify(crs: impl Into<Box<str>>, message: impl Into<Box<str>>) -> CrateError {
        Self::Identify {
            crs: crs.into(),
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn transform_create(
        from: impl Into<Box<str>>,
        to: impl Into<Box<str>>,
        message: impl Into<Box<str>>,
    ) -> CrateError {
        Self::TransformCreate {
            from: from.into(),
            to: to.into(),
            reason: CrsReason::Other,
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn transform(
        from: impl Into<Box<str>>,
        to: impl Into<Box<str>>,
        message: impl Into<Box<str>>,
    ) -> CrateError {
        Self::Transform {
            from: from.into(),
            to: to.into(),
            reason: CrsReason::Other,
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn vertical_units(crs: impl Into<Box<str>>, message: impl Into<Box<str>>) -> CrateError {
        Self::VerticalUnits {
            crs: crs.into(),
            message: message.into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn metric_units(crs: impl Into<Box<str>>, message: impl Into<Box<str>>) -> CrateError {
        Self::MetricUnits {
            crs: crs.into(),
            message: message.into(),
        }
        .into()
    }
}

/// Rewrap a CRS failure without losing typed resource or readmission control.
/// Callers supply the operation-specific CRS envelope; this helper only
/// preserves these exceptional kinds and never passes ordinary errors through.
pub(crate) fn preserve_resource_error(
    error: CrateError,
    rewrap: impl FnOnce(&CrateError) -> CrateError,
) -> CrateError {
    if matches!(
        error.kind(),
        ErrorKind::Resource(_)
            | ErrorKind::SelectionPolicyChanged
            | ErrorKind::IntegrationIncomplete { .. }
    ) {
        return error;
    }
    rewrap(&error)
}

#[cfg(test)]
mod tests {
    use super::{CrsError, CrsReason};
    use crate::geometry::GeometryErrorKind;

    #[test]
    fn transform_envelope_preserves_cause_not_diagnostic_wording() {
        let message = "Point outside of projection domain";
        let wrap = |error| {
            CrsError::wrap_transform_with_diagnostic(
                "source",
                "target",
                error,
                Some("grid unavailable"),
            )
        };
        let domain = wrap(GeometryErrorKind::projection_domain(message));
        let generic = wrap(GeometryErrorKind::projection(message));
        assert_eq!(domain.to_string(), generic.to_string());
        assert!(domain.is_projection_domain());
        assert_eq!(generic.crs_reason(), CrsReason::Other);
    }
}
