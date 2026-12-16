//! Held-operation stage facts for directional domain transport and conditioning.
//!
//! The native walk owns preparation, kernel, lookup and finalization order.
//! Inspection copies inert coefficients and parameters in shorter loans; every
//! returned program still borrows its enclosing coordinate request. Point
//! execution, adaptive selection and reader ownership stay with that request.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use smol_str::SmolStr;

use super::SpaceCoordinateRequest;
#[cfg(test)]
use crate::crs::ProjDirection;
use crate::crs::in_core::tmerc_directional_terms;
use crate::crs::{
    DispatcherFallback, NativeInvocationContext, NativeStage, SelectionPolicyReceipt, StageEvent,
    StageFamily, StageFrame, StageKernel, UnitKernel,
};
use crate::error::Result;

mod affine;
mod conditioning;
mod datum;
mod fixed_map;
mod grid;
mod grid_partition;
mod grid_trace;
mod independence;
mod linear;
mod local;
mod path;
mod program;
mod projection_range;
use projection_range::Projection;
mod ranges;
mod raw_conditioning;
mod raw_construction;
pub(crate) use raw_construction::binary64_cell;
mod restriction;
mod selection;
mod subdivision;
mod surface;
mod walk;
pub(crate) use conditioning::{CoordinateChartAffine, FixedCoordinateAffine};
pub(crate) use grid_partition::{ForwardGridCell, ForwardGridPartition, WorkingGridCell};
pub(crate) use linear::{AffinePhase, NativeInputAxis, NativeInputProduct};
pub(crate) use ranges::{CoordinateBoxDomain, CoordinateBoxImage};
pub(crate) use raw_conditioning::RawCoordinateSample;
pub(crate) use restriction::{
    CoordinateDomainRelation, CoordinateDomainRequirement, CoordinateGeographicBoxRegularity,
    CoordinateMapDomain, CoordinateMapUse, CoordinateNormalArc,
};
pub(crate) use selection::{ObservedCoordinateBranch, SourceNominationCell};
pub(crate) use subdivision::GridSubdivision;
pub(super) use surface::InverseSurface;
pub(crate) use surface::{CoordinateSurfaceRegularity, InverseDomain};
use walk::{NativeTable, NativeWalk};

/// An actual stage occurrence's address-only identity within the held operation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct StageKey {
    identity: usize,
    direction: i32,
    candidate: i32,
}

/// Constructor mathematics retained only by this actual held request.
///
/// Native stage identities remain live for the request. Arithmetic capability,
/// including an unavailable constructor profile, is prepared once per occurrence;
/// mutable invocation, nomination and datum snapshots are captured separately.
#[derive(Default)]
pub(super) struct ProjectionPreparation {
    entries: BTreeMap<StageKey, Option<Rc<Projection>>>,
}

impl ProjectionPreparation {
    fn kernel(
        preparation: &RefCell<Self>,
        key: StageKey,
        initialize: impl FnOnce() -> Option<Projection>,
    ) -> Kernel {
        let projection = preparation
            .borrow_mut()
            .entries
            .entry(key)
            .or_insert_with(|| initialize().map(Rc::new))
            .as_ref()
            .map(Rc::clone);
        Kernel::Projection(projection)
    }
}

/// Copied unit rules; names own no borrowed native string or reader.
struct Units {
    horizontal: [AngularUnitLane; 2],
    vertical_scale: f64,
    time_in: SmolStr,
    time_out: SmolStr,
}

/// One native horizontal unit rule. Keep the factor and pinned angular
/// quanta aligned even when an earlier axis operation permutes input lanes.
#[derive(Clone, Copy)]
struct AngularUnitLane {
    factor: f64,
    /// Constructor-direction input and output quantum, respectively.
    quanta: [f64; 2],
    /// Native mode; unsupported values are left to the proof consumer to decline.
    mode: i32,
}

impl AngularUnitLane {
    /// Quanta in actual execution order, without interpreting their mode.
    const fn directed_quanta(self, forward: bool) -> (f64, f64) {
        let [input, output] = self.quanta;
        if forward {
            (input, output)
        } else {
            (output, input)
        }
    }
}

impl Units {
    fn capture(kernel: &UnitKernel<'_>) -> Self {
        let own = |text: &std::ffi::CStr| SmolStr::new(text.to_string_lossy());
        let [x, y, vertical_scale] = kernel.factor;
        let [input_x, input_y] = kernel.quantum_in;
        let [output_x, output_y] = kernel.quantum_out;
        let [mode_x, mode_y] = kernel.mode;
        Self {
            horizontal: [
                AngularUnitLane {
                    factor: x,
                    quanta: [input_x, output_x],
                    mode: mode_x,
                },
                AngularUnitLane {
                    factor: y,
                    quanta: [input_y, output_y],
                    mode: mode_y,
                },
            ],
            vertical_scale,
            time_in: own(kernel.time_in),
            time_out: own(kernel.time_out),
        }
    }
}

/// Fresh linear/datum metadata or shared immutable projection arithmetic.
enum Kernel {
    Common,
    Affine(proj_sys::GometryProjAffine),
    Axis(proj_sys::GometryProjAxis),
    Units(Units),
    /// Constructor-resolved coordinate overwrites, identical in both directions.
    CoordinateSet(proj_sys::GometryProjCoordinateSet),
    /// A recognized projection with its once-prepared actual arithmetic law.
    /// None is unavailable mathematics, never an empty/domain conclusion.
    Projection(Option<Rc<Projection>>),
    /// Native geodetic/geocentric conversion; admitted only in a datum group.
    Cartesian,
    /// Static/dynamic native parameters; only qualified static groups use a law.
    Helmert(proj_sys::GometryProjHelmert),
    /// Native Z-only stack operations used around a two-dimensional datum shift.
    ZStack {
        push: bool,
    },
}

impl Kernel {
    fn projection(&self) -> Option<&Projection> {
        match self {
            Self::Projection(projection) => projection.as_deref(),
            Self::Common
            | Self::Affine(_)
            | Self::Axis(_)
            | Self::Units(_)
            | Self::CoordinateSet(_)
            | Self::Cartesian
            | Self::Helmert(_)
            | Self::ZStack { .. } => None,
        }
    }
}

/// One resolved kernel and its actual native preparation/finalization frame.
#[expect(
    clippy::struct_excessive_bools,
    reason = "callback presence, wrapping, directional omission and motion are independent native facts"
)]
struct Stage {
    key: StageKey,
    family: StageFamily,
    units: [i32; 2],
    flags: i32,
    frame: StageFrame,
    kernel: Kernel,
    /// Actual callback presence, independent of whether its mathematics is known.
    has_directional_kernel: bool,
    has_longitude_wrap: bool,
    /// A one-way omission prevents lending a paired scalar forward/inverse law.
    has_directional_omission: bool,
    /// Checked invocation metadata on an actual root, not an internal child guess.
    invocation: Option<NativeInvocationContext>,
    /// The final execution's physical-epoch predicate on this exact root.
    motion_admitted: bool,
    /// Kernel-only quotient-surface law copied beside its actual native owner.
    surface: Option<crate::crs::NativeSurfaceKernel>,
    /// Inert native nomination metadata, retained only on actual candidate roots.
    nomination: Option<selection::CandidateNomination>,
}

impl Stage {
    fn capture(
        stage: &mut NativeStage<'_>,
        preparation: &RefCell<ProjectionPreparation>,
        motion: Option<(f64, f64)>,
    ) -> Result<Self> {
        let key = StageKey {
            identity: stage.identity(),
            direction: stage.direction(),
            candidate: stage.candidate(),
        };
        let mut kernel = match stage.kernel()? {
            StageKernel::CommonParameters => Kernel::Common,
            StageKernel::Affine(kernel) => Kernel::Affine(kernel),
            StageKernel::Axis(kernel) => Kernel::Axis(kernel),
            StageKernel::Units(kernel) => Kernel::Units(Units::capture(&kernel)),
            StageKernel::CoordinateSet(kernel) => Kernel::CoordinateSet(kernel),
            StageKernel::Helmert(parameters) => Kernel::Helmert(parameters),
            parameters @ (StageKernel::Radial(_)
            | StageKernel::Polar(_)
            | StageKernel::Mollweide(_)
            | StageKernel::Azimuthal(_)
            | StageKernel::Cylindrical(_)
            | StageKernel::EqualAreaCone(_)
            | StageKernel::MeridionalCone(_)
            | StageKernel::Pseudocylindrical(_)
            | StageKernel::Orthographic(_)
            | StageKernel::TrigPseudocylindrical(_)
            | StageKernel::Sinusoidal(_)
            | StageKernel::Sterea(_)
            | StageKernel::Mercator(_)) => {
                ProjectionPreparation::kernel(preparation, key, || Projection::capture(&parameters))
            },
        };
        let mut has_longitude_wrap = false;
        let mut has_directional_omission = false;
        let mut ordinary_tmerc = true;
        let mut stack_axes = 0_u8;
        stage.visit_parameters(|parameter| {
            let bytes = parameter.to_bytes();
            let parameter = bytes.strip_prefix(b"+").unwrap_or(bytes);
            has_longitude_wrap |= parameter == b"lon_wrap" || parameter.starts_with(b"lon_wrap=");
            has_directional_omission |= matches!(parameter, b"omit_fwd" | b"omit_inv")
                || parameter.starts_with(b"omit_fwd=")
                || parameter.starts_with(b"omit_inv=");
            if parameter == b"approx"
                || parameter.starts_with(b"approx=")
                || parameter.starts_with(b"algo=") && parameter != b"algo=poder_engsager"
            {
                ordinary_tmerc = false;
            }
            stack_axes |= match parameter {
                b"v_1" => 1,
                b"v_2" => 2,
                b"v_3" => 4,
                b"v_4" => 8,
                _ => 0,
            };
            Ok(())
        })?;
        if matches!(kernel, Kernel::Common) {
            match stage.method().map(std::ffi::CStr::to_bytes) {
                Some(b"cart") if stage.family() == StageFamily::CartesianDatum => {
                    kernel = Kernel::Cartesian;
                },
                Some(b"push" | b"pop") if stack_axes == 4 => {
                    let forward_push = stage
                        .method()
                        .is_some_and(|method| method.to_bytes() == b"push");
                    kernel = Kernel::ZStack {
                        push: forward_push == (stage.direction() > 0),
                    };
                },
                _ => {},
            }
        }
        // Both gnomonic constructors clear eccentricity. Their preserved native
        // flattening distinguishes the actual spherical and geodesic kernels.
        if matches!(kernel, Kernel::Common)
            && stage.family() == StageFamily::Projection
            && stage
                .method()
                .is_some_and(|method| method.to_bytes() == b"gnom")
        {
            kernel = ProjectionPreparation::kernel(preparation, key, || Some(Projection::Gnomonic));
        } else if matches!(kernel, Kernel::Common)
            && stage.family() == StageFamily::Projection
            && ordinary_tmerc
            && stage
                .method()
                .is_some_and(|method| matches!(method.to_bytes(), b"tmerc" | b"utm" | b"etmerc"))
        {
            // The pinned context starts with INI loading complete and the
            // Poder/Engsager default. Explicit auto/approx algorithms above do
            // not borrow this law. Frame values are the resolved native values,
            // including UTM's constructor-imposed meridian, scale and origin.
            let frame = stage.frame();
            if frame.flattening.is_finite()
                && frame.flattening.abs() <= 1.0 / 150.0
                && frame.scale.is_finite()
                && frame.scale > 0.0
            {
                kernel = ProjectionPreparation::kernel(preparation, key, || {
                    Some(Projection::Tmerc(tmerc_directional_terms(
                        frame.semi_major,
                        frame.flattening,
                        frame.scale,
                        frame.latitude_origin,
                    )))
                });
            }
        }
        // Capture surface metadata before probing the invocation: either may
        // fail, and invocation must not replace an earlier surface error.
        let family = stage.family();
        let units = stage.units();
        let flags = stage.preparation_flags();
        let frame = stage.frame();
        let has_directional_kernel = stage.has_directional_kernel();
        let surface = stage.surface_kernel()?;
        let nomination = (stage.depth() == 1 && stage.event() == StageEvent::Enter)
            .then(|| selection::CandidateNomination::capture(stage))
            .flatten();
        let invocation = if stage.depth() <= 1 && stage.event() == StageEvent::Enter {
            stage.invocation_context()?
        } else {
            None
        };
        let motion_admitted = motion.is_none_or(|(source, target)| {
            stage.depth() <= 1
                && stage.event() == StageEvent::Enter
                && stage.admits_point_motion(source, target)
        });
        Ok(Self {
            key,
            family,
            units,
            flags,
            frame,
            kernel,
            has_directional_kernel,
            has_longitude_wrap,
            has_directional_omission,
            invocation,
            motion_admitted,
            surface,
            nomination,
        })
    }
}

/// The actual fixed local owner or one request-scoped native stage walk.
enum Backend {
    Identity,
    Local,
    Native { table: NativeTable },
}

impl Backend {
    /// Complete native inspection, for queries of deduplicated stages rather than occurrences.
    const fn complete_table(&self) -> Option<&NativeTable> {
        match self {
            Self::Native { table } if table.is_complete() => Some(table),
            Self::Identity | Self::Local | Self::Native { .. } => None,
        }
    }
}

/// One invocation's directional operation facts, bound to the actual held request.
pub(crate) struct StageProgram<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
    backend: Backend,
    /// Native fallback ordinal, not availability or a successful-choice promise.
    fallback: Option<DispatcherFallback>,
    /// Genuine source time lane supplied by the held execution plan.
    source_epoch: Option<f64>,
    /// A separate final epoch obligation; affine-only owners remain conservative.
    external_motion: bool,
}

impl<'map, 'request> StageProgram<'map, 'request> {
    pub(super) fn capture(request: &'map SpaceCoordinateRequest<'request>) -> Result<Self> {
        let receipt = request.selection_policy_receipt();
        let super::request::StageInvocation {
            fallback,
            source_epoch,
            motion,
        } = request.stage_invocation_context()?;
        let external_motion = motion.is_some();
        let backend = if request.is_coordinate_identity() {
            Backend::Identity
        } else if request.in_core_operation().is_some() {
            Backend::Local
        } else {
            Backend::Native {
                table: NativeTable::capture(request, motion)?,
            }
        };
        Ok(Self {
            request,
            receipt,
            backend,
            fallback,
            source_epoch,
            external_motion,
        })
    }
}

/// Inspect original constructor metadata for native-boundary controls.
#[cfg(test)]
fn inspect_kernel<T>(
    request: &SpaceCoordinateRequest<'_>,
    mut read: impl FnMut(StageKey, StageKernel<'_>) -> Option<T>,
) -> T {
    let mut result = None;
    request
        .visit_stages(ProjDirection::Forward, |stage| {
            if result.is_none() && stage.event() == StageEvent::Kernel {
                let key = StageKey {
                    identity: stage.identity(),
                    direction: stage.direction(),
                    candidate: stage.candidate(),
                };
                result = read(key, stage.kernel()?);
            }
            Ok(())
        })
        .expect("the actual held constructor can be inspected");
    result.expect("the actual held constructor remains in its native walk")
}
