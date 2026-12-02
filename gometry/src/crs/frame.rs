//! Coordinate reference frames, epoch compatibility, and frame changes.

use std::sync::Arc;

use smol_str::SmolStr;

use crate::crs;
use crate::crs::CrsError;
use crate::error::Result;
use crate::geometry::space::Space;

pub(crate) type Crs = SmolStr;

/// Frame-compatibility errors: operands or collection items disagree on CRS
/// or coordinate-epoch metadata. Pairwise conflicts surface as
/// `gometry.CRSMismatchError`; a malformed single frame surfaces as
/// `gometry.CRSError`.
#[derive(Debug)]
pub(crate) enum FrameError {
    CrsMismatch {
        operation: Box<str>,
        left: Option<Crs>,
        right: Option<Crs>,
    },
    EpochMismatch {
        operation: Box<str>,
        left: Option<f64>,
        right: Option<f64>,
    },
    SharedCrs {
        context: Box<str>,
        index: usize,
        first: Option<Crs>,
        other: Option<Crs>,
    },
    SharedEpoch {
        context: Box<str>,
        index: usize,
        first: Option<f64>,
        other: Option<f64>,
    },
    EmbeddedCrsConflict {
        explicit: Crs,
        embedded: Crs,
        source: Box<str>,
    },
    OutputSridConflict {
        srid: u32,
        source: Crs,
        destination: Crs,
    },
    EpochRequiresCrs,
    EpochRequiresAdmittedCrs {
        crs: Crs,
    },
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CrsMismatch {
                operation,
                left,
                right,
            } => write!(
                formatter,
                "{operation} requires matching CRS metadata: both operands must share one CRS, \
                 or both be CRS-free; got {} and {}; use with_space(...) or to_space(...) \
                 to align them",
                crs_label(left.as_ref().map(Crs::as_str)),
                crs_label(right.as_ref().map(Crs::as_str)),
            ),
            Self::EpochMismatch {
                operation,
                left,
                right,
            } => write!(
                formatter,
                "{operation} requires matching coordinate epoch metadata: both operands must \
                 share one epoch, or both be epoch-free; got {} and {}",
                epoch_label(*left),
                epoch_label(*right),
            ),
            Self::SharedCrs {
                context,
                index,
                first,
                other,
            } => write!(
                formatter,
                "{context} requires one shared CRS; item 0 has {}, item {index} has {}",
                crs_label(first.as_ref().map(Crs::as_str)),
                crs_label(other.as_ref().map(Crs::as_str)),
            ),
            Self::SharedEpoch {
                context,
                index,
                first,
                other,
            } => write!(
                formatter,
                "{context} requires one shared coordinate epoch; item 0 has {}, \
                 item {index} has {}",
                epoch_label(*first),
                epoch_label(*other),
            ),
            Self::EmbeddedCrsConflict {
                explicit,
                embedded,
                source,
            } => write!(
                formatter,
                "crs argument {explicit:?} conflicts with the embedded {source} {embedded:?}; \
                 omit crs= or align them",
            ),
            Self::OutputSridConflict {
                srid,
                source,
                destination,
            } => write!(
                formatter,
                "output SRID {srid} resolves to {destination:?}, which conflicts with the \
                 geometry CRS {source:?}",
            ),
            Self::EpochRequiresCrs => write!(
                formatter,
                "a coordinate epoch requires a CRS in the complete Space"
            ),
            Self::EpochRequiresAdmittedCrs { crs } => write!(
                formatter,
                "a coordinate epoch is not admitted for CRS {}; remove epoch= or transform to \
                 a CRS that admits coordinate epochs first",
                crs.as_str(),
            ),
        }
    }
}

impl std::error::Error for FrameError {}

pub(crate) fn crs_label(crs: Option<&str>) -> String {
    crs.map_or_else(|| "None".to_owned(), |value| format!("{value:?}"))
}

pub(crate) fn epoch_label(epoch: Option<f64>) -> String {
    epoch.map_or_else(|| "None".to_owned(), |value| value.to_string())
}

/// A geometry's coordinate reference frame: a CRS, optionally with a coordinate
/// epoch. Encodes the invariant that an epoch requires a CRS (a coordinate
/// epoch dates a *CRS* realization) — there is no epoch-without-CRS variant, so
/// the illegal state is unrepresentable rather than runtime-guarded (#37).
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum Frame {
    /// No CRS (and therefore no epoch) — CRS-free coordinates.
    #[default]
    None,
    /// A CRS with no coordinate epoch.
    Crs(Crs),
    /// A CRS with an admitted coordinate epoch.
    CrsEpoch(Crs, f64),
}

/// Resolved metadata and transform options for a complete Space conversion.
#[derive(Clone, Debug)]
pub(crate) struct GeometryTransformFrame {
    pub(crate) source: Crs,
    pub(crate) target: Crs,
    pub(crate) options: crs::TransformOptions,
    pub(crate) state: Arc<crs::RuntimeState>,
}

impl Frame {
    /// Build from optional parts, enforcing geometry epoch admission at the
    /// shared frame boundary. A dynamic datum or the WGS 84 ensemble
    /// (EPSG:6326), including a CRS derived from that ensemble, admits an
    /// epoch; dynamic members of another ensemble do not.
    pub(crate) fn new(crs: Option<Crs>, epoch: Option<f64>) -> Result<Self> {
        match (crs, epoch) {
            (Some(crs), Some(epoch)) => {
                if !crs::admits_geometry_epoch(&crs)? {
                    return Err(FrameError::EpochRequiresAdmittedCrs { crs }.into());
                }
                Ok(Self::CrsEpoch(crs, epoch))
            },
            (Some(crs), None) => Ok(Self::Crs(crs)),
            (None, None) => Ok(Self::None),
            (None, Some(_)) => Err(FrameError::EpochRequiresCrs.into()),
        }
    }

    /// The CRS as a borrow.
    pub(crate) const fn crs_ref(&self) -> Option<&Crs> {
        match self {
            Self::Crs(crs) | Self::CrsEpoch(crs, _) => Some(crs),
            Self::None => None,
        }
    }

    /// The CRS code as `&str`.
    pub(crate) fn crs_str(&self) -> Option<&str> {
        self.crs_ref().map(Crs::as_str)
    }

    /// The CRS as an owned `Option<Crs>` (clones — for the construction/return
    /// sites that need to thread the CRS onward).
    pub(crate) fn crs_owned(&self) -> Option<Crs> {
        self.crs_ref().cloned()
    }

    /// The coordinate epoch, if any.
    pub(crate) const fn epoch(&self) -> Option<f64> {
        match self {
            Self::CrsEpoch(_, epoch) => Some(*epoch),
            Self::None | Self::Crs(_) => None,
        }
    }

    /// Guard an intentional metadata-only change between complete admitted
    /// frames. Attaching, clearing and restating labels need no overwrite flag.
    pub(crate) fn check_retag(&self, target: &Self, overwrite: bool) -> Result<()> {
        guard_crs_retag(self.crs_str(), target.crs_str(), overwrite)?;
        guard_epoch_retag(self.epoch(), target.epoch(), overwrite)
    }

    /// Resolve the common output frame for two operands.
    ///
    /// Presence must match (None/None ok; None/Some fails). Epochs keep the
    /// exact/presence rule. CRS labels may differ when they name the same
    /// frame under [`crs_operationally_equal`]; the **left** label is then
    /// preserved as output metadata — the coordinate result is commutative,
    /// the label is left-biased.
    ///
    /// This is coordinate-frame compatibility for computation. Geometry
    /// admission additionally resolves the model at the Space owner. Storage
    /// owners can require exact retained identity for lossless readback;
    /// structural value equality likewise keeps CRS labels distinct.
    pub(crate) fn compatible(&self, other: &Self, operation: &str) -> Result<Self> {
        Self::compatible_parts_at(
            self.crs_ref(),
            self.epoch(),
            other.crs_ref(),
            other.epoch(),
            operation,
            None,
        )
    }

    /// Resolve coordinate agreement under the operation's retained provider
    /// configuration, including alias comparison before topology preparation.
    pub(crate) fn compatible_at(
        &self,
        other: &Self,
        operation: &str,
        state: &crs::RuntimeState,
    ) -> Result<Self> {
        Self::compatible_parts_at(
            self.crs_ref(),
            self.epoch(),
            other.crs_ref(),
            other.epoch(),
            operation,
            Some(state),
        )
    }

    fn compatible_parts_at(
        left_crs: Option<&Crs>,
        left_epoch: Option<f64>,
        right_crs: Option<&Crs>,
        right_epoch: Option<f64>,
        operation: &str,
        state: Option<&crs::RuntimeState>,
    ) -> Result<Self> {
        let crs = match (left_crs, right_crs) {
            (None, None) => None,
            (Some(left), Some(right)) => {
                let equal =
                    crs_labels_operationally_equal_at(left.as_str(), right.as_str(), state)?;
                if equal {
                    Some(left.clone())
                } else {
                    return Err(FrameError::CrsMismatch {
                        operation: operation.into(),
                        left: Some(left.clone()),
                        right: Some(right.clone()),
                    }
                    .into());
                }
            },
            (left, right) => {
                return Err(FrameError::CrsMismatch {
                    operation: operation.into(),
                    left: left.cloned(),
                    right: right.cloned(),
                }
                .into());
            },
        };
        let epoch = match (left_epoch, right_epoch) {
            (Some(left), Some(right)) if epochs_equal(left, right) => Some(left),
            (None, None) => None,
            (left, right) => {
                return Err(FrameError::EpochMismatch {
                    operation: operation.into(),
                    left,
                    right,
                }
                .into());
            },
        };
        // Both optional parts came from existing `Frame` values, so their
        // combination preserves the enum's epoch/CRS invariant without a
        // second runtime CRS lookup.
        Ok(match (crs, epoch) {
            (Some(crs), Some(epoch)) => Self::CrsEpoch(crs, epoch),
            (Some(crs), None) => Self::Crs(crs),
            (None, None) => Self::None,
            (None, Some(_)) => unreachable!("existing frames never carry an epoch without a CRS"),
        })
    }
}

impl GeometryTransformFrame {
    /// Bind coordinate-operation metadata to an explicitly requested Space.
    ///
    /// The returned Space is the caller's exact target, including its model and
    /// an absent epoch. `None` means both frames are unreferenced and no CRS
    /// operation is needed; it does not waive source-to-target model mapping.
    /// A single missing CRS cannot define a coordinate map; metadata-only
    /// attachment or removal belongs to `with_space`.
    ///
    /// The source and target epochs are independently passed to operation
    /// selection. An absent target does not request temporal motion.
    pub(crate) fn for_spaces(
        source: &Space,
        target: Space,
        options: crs::TransformOptions,
    ) -> Result<(Option<Self>, Space)> {
        Self::for_spaces_with_state(source, target, options, crs::runtime_state_snapshot)
    }

    /// Resolve another operation in one already captured preparation runtime.
    ///
    /// Joint preparation uses this entry for both rendering and direct
    /// original-Space comparisons. Epoch and CRS admission is identical to
    /// `for_spaces`; no later global provider configuration participates.
    pub(crate) fn for_spaces_at(
        source: &Space,
        target: Space,
        options: crs::TransformOptions,
        state: Arc<crs::RuntimeState>,
    ) -> Result<(Option<Self>, Space)> {
        Self::for_spaces_with_state(source, target, options, || Ok(state))
    }

    /// Resolve metadata before acquiring runtime state. Unreferenced identities
    /// need no provider snapshot, and malformed endpoints keep their own errors.
    fn for_spaces_with_state(
        source: &Space,
        target: Space,
        mut options: crs::TransformOptions,
        state: impl FnOnce() -> Result<Arc<crs::RuntimeState>>,
    ) -> Result<(Option<Self>, Space)> {
        options.source_epoch = source.epoch();
        options.target_epoch = target.epoch();
        options.validate()?;
        let (source_crs, target_crs) = match (source.crs_owned(), target.crs_owned()) {
            (None, None) => return Ok((None, target)),
            (Some(source_crs), Some(target_crs)) => (source_crs, target_crs),
            _ => {
                return Err(CrsError::message(
                    "to_space requires both source and target CRS metadata; use with_space to change metadata without moving coordinates",
                ));
            },
        };
        let state = state()?;
        let frame = Self {
            source: source_crs,
            target: target_crs,
            options,
            state,
        };
        Ok((Some(frame), target))
    }
}

/// `with_space` declares what coordinates already mean — silently re-tagging one
/// declared CRS as another is almost always a reprojection mistake. Attaching
/// (``None`` -> crs), clearing (crs -> ``None``), and identical re-tags stay
/// free; a genuine relabel requires ``overwrite=True``.
fn guard_crs_retag(existing: Option<&str>, new: Option<&str>, overwrite: bool) -> Result<()> {
    if overwrite {
        return Ok(());
    }
    if let (Some(existing), Some(new)) = (existing, new)
        && existing != new
    {
        return Err(CrsError::message(format!(
            "with_space would re-tag CRS {existing:?} as {new:?} without moving coordinates; \
             use to_space to reproject, or pass overwrite=True to relabel deliberately"
        )));
    }
    Ok(())
}

/// The coordinate-epoch analogue of [`guard_crs_retag`]: changing a present
/// epoch to a different decimal year without moving coordinates is the same
/// silent-frame-change footgun as a CRS re-tag, so it requires
/// `overwrite=True`. Clearing (`new` is `None`) and setting a first epoch are
/// always allowed.
fn guard_epoch_retag(existing: Option<f64>, new: Option<f64>, overwrite: bool) -> Result<()> {
    if overwrite {
        return Ok(());
    }
    if let (Some(existing), Some(new)) = (existing, new)
        && !epochs_equal(existing, new)
    {
        return Err(CrsError::message(format!(
            "with_space would change the coordinate epoch from {existing} to {new} without \
             reprojecting; use to_space to transform between epochs, or pass overwrite=True to \
             relabel deliberately"
        )));
    }
    Ok(())
}

/// Exact equality of two coordinate epochs. Epochs are canonicalized at every
/// ingress (`-0.0 → 0.0`, non-finite rejected), so bit-exact `==` is the
/// intended metadata comparison — a decimal year is a discrete label, not a
/// measurement, so a tolerance check would be wrong (hence the `float_cmp`
/// allow lives here once instead of at each call site).
#[expect(clippy::float_cmp, reason = "epochs are canonical discrete labels")]
pub(crate) fn epochs_equal(left: f64, right: f64) -> bool {
    left == right
}

pub(crate) fn optional_epochs_equal(left: Option<f64>, right: Option<f64>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => epochs_equal(left, right),
        _ => false,
    }
}

/// Do two CRS labels name the same frame for computation — string-equal, or
/// operationally equivalent under PROJ's axis-order-agnostic comparison?
///
/// The epoch sibling of this question is [`epochs_equal`]. The literal equality
/// fast path means the common case never reaches PROJ or its comparison cache.
///
/// This is the *only* CRS-agreement predicate: a hand-rolled attribute
/// checklist was proposed and killed by counterexample (it unified EPSG:2180
/// with EPSG:2177, identical on datum/ellipsoid/prime meridian/units/dimension
/// yet ~3000 km apart, because the deriving conversion is load-bearing). Never
/// reintroduce one.
pub(crate) fn crs_operationally_equal(left: &Crs, right: &Crs) -> Result<bool> {
    crs_labels_operationally_equal(left.as_str(), right.as_str())
}

/// Compare serialized CRS labels using the same operational rule as frames.
///
/// Wire metadata may carry equivalent labels from different producers, so
/// string inequality is not enough to identify a conflict. Axis order is
/// ignored because gometry stores coordinates in explicit x/y order.
pub(crate) fn crs_labels_operationally_equal(left: &str, right: &str) -> Result<bool> {
    crs_labels_operationally_equal_at(left, right, None)
}

fn crs_labels_operationally_equal_at(
    left: &str,
    right: &str,
    state: Option<&crs::RuntimeState>,
) -> Result<bool> {
    if left == right {
        return Ok(true);
    }
    let comparison = crs::CrsComparison::IgnoreAxisOrder;
    state.map_or_else(
        || crs::same(left, right, comparison),
        |state| crs::same_with_state(left, right, comparison, state),
    )
}

pub(crate) fn optional_crs_labels_operationally_equal(
    left: Option<&str>,
    right: Option<&str>,
) -> Result<bool> {
    match (left, right) {
        (None, None) => Ok(true),
        (Some(left), Some(right)) => crs_labels_operationally_equal(left, right),
        _ => Ok(false),
    }
}

pub(crate) fn crs_arc(value: impl Into<Crs>) -> Crs {
    value.into()
}

/// Borrow a compile-time CRS definition without allocation or an inline-size limit.
pub(crate) const fn crs_arc_static(value: &'static str) -> Crs {
    SmolStr::new_static(value)
}

/// The WGS84 lon/lat label gometry stamps on geometry it originates itself:
/// grid cells and their coverages, decoded polylines, decoded `geojson`.
///
/// `OGC:CRS84` rather than `EPSG:4326` because it names the lon/lat axis order
/// these coordinates are actually stored in, and because it is what RFC 7946,
/// GeoParquet and GeoArrow all mandate.
///
/// It is a single constant because the two spellings are **not** interchangeable
/// as stored labels: `CRS(4326) != CRS("OGC:CRS84")` by design (object identity
/// is not operational compatibility), so a second spelling anywhere means two
/// parsers can produce arrays that refuse to concatenate. Route every stored
/// WGS84 label through here.
///
/// This is a *stored label*, not a computation reference frame. Code that
/// transforms **to** lon/lat for a geodesic calculation names its target
/// separately and must not use this.
pub(crate) const WGS84_LONLAT: &str = "OGC:CRS84";

/// [`WGS84_LONLAT`] as a ready-to-store [`Crs`].
pub(crate) const fn wgs84_crs() -> Crs {
    crs_arc_static(WGS84_LONLAT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    #[test]
    fn new_rejects_epoch_without_crs() {
        let err = Frame::new(None, Some(2020.0)).unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::ErrorKind::Frame(FrameError::EpochRequiresCrs)
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geometry_epoch_admission_covers_ensemble_derived_and_dynamic_frames() {
        for crs in ["EPSG:4326", "EPSG:3857", "EPSG:9000"] {
            let frame = Frame::new(Some(crs_arc_static(crs)), Some(2020.0)).unwrap();
            assert_eq!(frame.crs_str(), Some(crs));
            assert_eq!(frame.epoch(), Some(2020.0));
        }

        let err = Frame::new(Some(crs_arc_static("EPSG:2180")), Some(2020.0)).unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::ErrorKind::Frame(FrameError::EpochRequiresAdmittedCrs { .. })
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compatible_resolves_matching_frame_and_rejects_mismatch() {
        let wgs84 = Frame::new(Some(crs_arc_static("EPSG:4326")), Some(2020.0)).unwrap();
        let same = Frame::new(Some(crs_arc_static("EPSG:4326")), Some(2020.0)).unwrap();
        let other = Frame::new(Some(crs_arc_static("EPSG:3857")), Some(2020.0)).unwrap();

        let resolved = wgs84.compatible(&same, "union").unwrap();
        assert_eq!(resolved.crs_str(), Some("EPSG:4326"));
        assert_eq!(resolved.epoch(), Some(2020.0));

        let err = wgs84.compatible(&other, "union").unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::ErrorKind::Frame(FrameError::CrsMismatch { .. })
        ));
    }

    #[test]
    fn compatible_does_not_revalidate_existing_frames() {
        // Equal labels take the compatibility fast path. An unavailable CRS
        // models a valid frame retained across a later runtime reconfiguration:
        // compatibility has already selected its left metadata, so it
        // must not make another dynamic-CRS query while constructing the result.
        let left = Frame::CrsEpoch(crs_arc_static("urn:example:unavailable"), 2020.0);
        let right = Frame::CrsEpoch(crs_arc_static("urn:example:unavailable"), 2020.0);

        let resolved = left.compatible(&right, "union").unwrap();

        assert_eq!(resolved.crs_str(), Some("urn:example:unavailable"));
        assert_eq!(resolved.epoch(), Some(2020.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compatible_accepts_axis_order_aliases_and_keeps_left_label() {
        let epsg = Frame::new(Some(crs_arc_static("EPSG:4326")), None).unwrap();
        let crs84 = Frame::new(Some(crs_arc_static("OGC:CRS84")), None).unwrap();

        let left_epsg = epsg.compatible(&crs84, "intersection").unwrap();
        assert_eq!(left_epsg.crs_str(), Some("EPSG:4326"));

        let left_crs84 = crs84.compatible(&epsg, "intersection").unwrap();
        assert_eq!(left_crs84.crs_str(), Some("OGC:CRS84"));
    }

    /// The property that makes one relaxed rule safe everywhere: agreement is
    /// PROJ's axis-order-agnostic equivalence, which admits a pair only when
    /// the coordinates mean the same thing under either label.
    ///
    /// EPSG:2180 and EPSG:2177 are the standing counterexample — identical on
    /// datum, ellipsoid, prime meridian, units and dimension, so an attribute
    /// checklist would unify them, yet the same raw coordinate lands ~3000 km
    /// apart because the deriving conversion differs. 3857/3395 likewise
    /// (~32.75 km in Y), and 4326/4258 differ by datum.
    #[rstest::rstest]
    #[case::epsg_2180("EPSG:2180", "EPSG:2177")]
    #[case::epsg_3857("EPSG:3857", "EPSG:3395")]
    #[case::epsg_4326("EPSG:4326", "EPSG:4258")]
    #[case::epsg_4326_e37ab5f0("EPSG:4326", "EPSG:4979")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compatible_rejects_same_attribute_different_conversion(
        #[case] left: &'static str,
        #[case] right: &'static str,
    ) {
        let frame = |code: &'static str| Frame::new(Some(crs_arc_static(code)), None).unwrap();

        let Err(err) = frame(left).compatible(&frame(right), "intersection") else {
            panic!("{left} and {right} are different frames, yet resolved to one label");
        };
        assert!(
            matches!(
                err.kind(),
                crate::error::ErrorKind::Frame(FrameError::CrsMismatch { .. })
            ),
            "{left} vs {right} must fail as a CRS mismatch, got {err:?}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn complete_frame_retag_guards_present_labels_and_allows_clearing() {
        let frame = Frame::new(Some(crs_arc_static("EPSG:4326")), Some(2020.0)).unwrap();

        frame.check_retag(&Frame::None, false).unwrap();
        frame.check_retag(&frame, false).unwrap();
        let target = Frame::new(Some(crs_arc_static("EPSG:3857")), None).unwrap();
        let retag = frame.check_retag(&target, false).unwrap_err();
        assert!(matches!(
            retag.kind(),
            crate::error::ErrorKind::Crs(crate::crs::CrsError::Message(_))
        ));

        let epoch = Frame::new(Some(crs_arc_static("EPSG:4326")), Some(2021.0)).unwrap();
        assert!(matches!(
            frame.check_retag(&epoch, false).unwrap_err().kind(),
            crate::error::ErrorKind::Crs(crate::crs::CrsError::Message(_)),
        ));
        frame.check_retag(&epoch, true).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn complete_space_target_keeps_requested_model_and_epoch() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::restored(
            Frame::CrsEpoch(crs_arc_static("EPSG:4326"), 2020.0),
            GeometryModel::Planar,
        );
        let target = Space::restored(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Chart,
        );
        let (operation, output) = GeometryTransformFrame::for_spaces(
            &source,
            target.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        assert_eq!(output, target);
        let operation = operation.unwrap();
        assert_eq!(operation.options.source_epoch, Some(2020.0));
        assert_eq!(operation.options.target_epoch, None);
        assert!(
            crate::crs::TransformPlan::from_geometry_frame(operation)
                .unwrap()
                .is_identity()
        );

        let static_target = Space::restored(
            Frame::Crs(crs_arc_static("EPSG:2180")),
            GeometryModel::Planar,
        );
        let (operation, output) = GeometryTransformFrame::for_spaces(
            &source,
            static_target.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        assert_eq!(output, static_target);
        let operation = operation.unwrap();
        assert_eq!(operation.options.source_epoch, Some(2020.0));
        assert_eq!(operation.options.target_epoch, None);

        let target = Space::restored(
            Frame::CrsEpoch(crs_arc_static("EPSG:4326"), 2025.0),
            GeometryModel::Spherical,
        );
        let (operation, output) = GeometryTransformFrame::for_spaces(
            &static_target,
            target.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        assert_eq!(output, target);
        let operation = operation.unwrap();
        assert_eq!(operation.options.source_epoch, None);
        assert_eq!(operation.options.target_epoch, Some(2025.0));
    }

    #[test]
    fn complete_space_operations_share_the_supplied_preparation_runtime() {
        use crate::geometry::space::{GeometryModel, Space};

        let state = Arc::new(crs::RuntimeState {
            generation: 41,
            config: Arc::new(crs::RuntimeConfig {
                search_paths: Some(vec!["preparation-owned-resources".to_owned()]),
                user_writable_directory: None,
            }),
        });
        let source = Space::restored(
            Frame::CrsEpoch(crs_arc_static("EPSG:4326"), 2020.0),
            GeometryModel::Spherical,
        );
        let comparison = Space::restored(
            Frame::CrsEpoch(crs_arc_static("EPSG:4326"), 2025.0),
            GeometryModel::Chart,
        );
        let render = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        for target in [comparison, render] {
            let (operation, output) = GeometryTransformFrame::for_spaces_at(
                &source,
                target.clone(),
                TransformOptions::default(),
                Arc::clone(&state),
            )
            .unwrap();
            let operation = operation.unwrap();
            assert!(Arc::ptr_eq(&operation.state, &state));
            assert_eq!(output, target);
            assert_eq!(operation.options.source_epoch, Some(2020.0));
            assert_eq!(operation.options.target_epoch, target.epoch());
        }
    }

    #[test]
    fn complete_space_transform_requires_a_coordinate_map() {
        let unreferenced = Space::default();
        let (operation, target) = GeometryTransformFrame::for_spaces(
            &unreferenced,
            unreferenced.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        assert!(operation.is_none());
        assert_eq!(target, unreferenced);

        let referenced = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        GeometryTransformFrame::for_spaces(
            &unreferenced,
            referenced.clone(),
            TransformOptions::default(),
        )
        .unwrap_err();
        GeometryTransformFrame::for_spaces(&referenced, unreferenced, TransformOptions::default())
            .unwrap_err();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn explicit_target_epoch_uses_the_same_frame_admission_policy() {
        let source = Space::new_planar(Some(crs_arc_static("EPSG:4326")), Some(2020.0)).unwrap();
        for crs in ["EPSG:4326", "EPSG:3857", "EPSG:9000"] {
            let target = Space::new_planar(Some(crs_arc_static(crs)), Some(2025.5)).unwrap();
            let (operation, output) = GeometryTransformFrame::for_spaces(
                &source,
                target.clone(),
                TransformOptions::default(),
            )
            .unwrap();
            assert_eq!(output, target);
            assert_eq!(operation.unwrap().options.target_epoch, Some(2025.5));
        }

        let err = Space::new_planar(Some(crs_arc_static("EPSG:2180")), Some(2025.5)).unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::ErrorKind::Frame(FrameError::EpochRequiresAdmittedCrs { .. })
        ));
    }
}
