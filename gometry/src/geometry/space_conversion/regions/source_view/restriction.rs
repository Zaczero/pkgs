//! Existing straight and curved restriction owners in one bank-piece namespace.
//!
//! Curved spherical carriers retain the existing native window source and its
//! original sampler. The common source choice delegates topology and fields;
//! it never substitutes an endpoint chord for that carrier.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::spherical_window::SphericalWindowSource;
use super::super::window::{WindowDrawing, WindowSource};
use super::super::{ConversionPrecision, GeodesicMetric, RegionAccounts, SourceArcContext};
use super::{
    BankAssembly, BankDart, BankPiece, BankedDrawing, CellSelection, DerivedBankView, RegionSource,
    SourceView,
};
use crate::error::Result;
use crate::geometry::graph::SourceCell;
use crate::geometry::{Bounds, CoordinateAxes};

/// A source rectangle may retain literal straight or admitted native curved spans.
pub(super) type SourceRestriction<C> = SourceView<WindowSource<Arc<C>>, SphericalWindowSource>;

/// Source-only restriction data after a temporary inspection borrow has ended.
///
/// The native spherical view already owns its SAME original Arc. Reattachment
/// preserves that authority; no second original construction is introduced.
pub(in crate::geometry::space_conversion) enum SourceRestrictionDrawing {
    Straight(WindowDrawing),
    Spherical(SphericalWindowSource),
}

/// Longitude-bank closure issued by the source admission owner.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion::regions) enum WindowClosure {
    /// Keep prescribed native longitude banks separate.
    SeparateBanks,
    /// The selected windows share a held bank whose physical seam is continuous.
    CommonBank,
}

/// Source-only replacement prepared before ownership leaves the previous seed.
#[expect(
    clippy::large_enum_variant,
    reason = "one pending restriction is consumed into the same source owner; boxed drawings would add a transient allocation to the repair path"
)]
pub(in crate::geometry::space_conversion::regions) enum SourceReplacement {
    /// Fully drawn/sewn incidence after its inspection loan has ended.
    Drawing(BankedDrawing),
    /// A finite requested preimage cover, constructed on the SAME owned original.
    Windows {
        windows: Vec<Bounds>,
        closure: WindowClosure,
    },
    /// An actual source-only drawing prepared against the current native owner.
    NativeDrawing(SourceRestrictionDrawing),
    /// Restrict current pieces under their issued straight or native-interval laws.
    CurrentWindows(CurrentSourceWindows),
}

/// Source-owned current-piece restriction instructions.
///
/// SourceView issues only available laws before ownership and successful
/// preparation are retired.
pub(in crate::geometry::space_conversion::regions) struct CurrentSourceWindows {
    /// Components without an issued source law retain their original current data.
    pieces: Vec<CurrentPieceRestriction>,
}

/// Source-owned choice for one current piece, not a target admission.
pub(super) enum CurrentPieceRestriction {
    /// Keep all current incidence, samplers and independent original uses.
    Preserve,
    /// Clip a straight drawing to issued logical-coordinate windows.
    ///
    /// Execution-input producers have already included their affine displacement
    /// and rounding collars. Consumption must not widen those windows again.
    Cartesian(Vec<Bounds>),
    /// Native current drawing with retained face, sampler and record authority.
    Native(super::super::spherical_window::CurrentSourceDrawing),
    /// Every actual input is excluded by a complete source-owned cover.
    Discard,
}

impl SourceReplacement {
    /// Retire the old view before constructing and staging its replacement.
    pub(in crate::geometry::space_conversion::regions) fn build<C: RegionSource>(
        self,
        current: SourceView<C>,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut impl RegionAccounts,
    ) -> Result<DerivedBankView<C>> {
        match self {
            Self::Drawing(drawing) => Ok(drawing.with_source(current.into_native_owner())),
            Self::NativeDrawing(drawing) => match current {
                SourceView::Native(source) => {
                    drawing.into_banks(Arc::new(source), WindowClosure::SeparateBanks)
                },
                SourceView::Banked(_) => Err(crate::geometry::GeometryErrorKind::message(
                    "a native drawing belongs to its inspected native source",
                )),
            },
            Self::Windows { windows, closure } => {
                let source = match current {
                    SourceView::Native(source) => Arc::new(source),
                    SourceView::Banked(_) => {
                        return Err(crate::geometry::GeometryErrorKind::message(
                            "original-source windows cannot replace a current bank",
                        ));
                    },
                };
                // Bounded source dispatch retains a window-capable native
                // owner. Other prepared source families never
                // issue this constructor-specific replacement instruction.
                let drawing = Arc::clone(&source)
                    .draw_source_windows(&windows, axes, context, precision, budget)?
                    .expect("a deferred source factory retains its native window constructor");
                drawing.into_banks(source, closure)
            },
            Self::CurrentWindows(drawing) => drawing.build(current),
        }
    }
}

impl CurrentSourceWindows {
    /// Retain one issued restriction instruction for each inspected current piece.
    pub(super) const fn new(pieces: Vec<CurrentPieceRestriction>) -> Self {
        Self { pieces }
    }

    /// Apply the issued choices to the same current bank without remapping its source.
    pub(in crate::geometry::space_conversion::regions) fn build<C: RegionSource>(
        self,
        current: SourceView<C>,
    ) -> Result<DerivedBankView<C>> {
        let SourceView::Banked(source) = current else {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a current-bank restriction belongs to its inspected bank",
            ));
        };
        let mut pieces = self.pieces.into_iter();
        source.restrict_piece_windows(|_| {
            pieces
                .next()
                .expect("the issuing owner retained every current piece")
        })
    }
}

impl SourceRestrictionDrawing {
    /// Reuse exact straight-source window incidence without retaining its Arc loan.
    pub(in crate::geometry::space_conversion::regions) fn straight<C: RegionSource>(
        source: C,
        windows: &[Bounds],
        selection: &CellSelection,
    ) -> Result<Self> {
        let view = WindowSource::build_windows(source, windows, selection)?;
        let (source, drawing) = view.into_drawing();
        drop(source);
        Ok(Self::Straight(drawing))
    }

    pub(super) fn with_source<C: RegionSource>(self, source: Arc<C>) -> SourceRestriction<C> {
        match self {
            Self::Straight(drawing) => {
                SourceView::Native(WindowSource::from_drawing(source, drawing))
            },
            Self::Spherical(view) => {
                debug_assert!(
                    std::ptr::eq(view.source_catalog(), source.source_catalog()),
                    "a curved restriction retains its inspected original catalog",
                );
                SourceView::Banked(view)
            },
        }
    }

    /// Assemble the restriction with its source-issued longitude-bank closure.
    pub(in crate::geometry::space_conversion::regions) fn into_banks<C: RegionSource>(
        self,
        source: Arc<C>,
        closure: WindowClosure,
    ) -> Result<DerivedBankView<C>> {
        let seams = match (&self, closure) {
            (Self::Spherical(view), WindowClosure::CommonBank) => view.common_bank_seam_pairs()?,
            _ => Vec::new(),
        };
        let (pole_nodes, pole_spans) = match (&self, closure) {
            (Self::Spherical(view), WindowClosure::CommonBank) => view.common_bank_pole_fibers(),
            _ => (Vec::new(), Vec::new()),
        };
        let piece = BankPiece {
            view: self.with_source(Arc::clone(&source)),
            bindings: BTreeMap::new(),
            approach_spans: BTreeSet::new(),
        };
        DerivedBankView::build_shared(source, |_| {
            let mut assembly = BankAssembly::disjoint(vec![piece]);
            assembly.nodes = pole_nodes
                .into_iter()
                .map(|pair| pair.map(|node| super::BankNode { piece: 0, node }))
                .collect();
            assembly.collapsed = pole_spans
                .into_iter()
                .map(|dart| BankDart { piece: 0, dart })
                .collect();
            assembly.spans = seams
                .into_iter()
                .map(|pair| pair.map(|dart| BankDart { piece: 0, dart }))
                .collect();
            Ok(assembly)
        })
    }
}

impl<C: RegionSource> SourceRestriction<C> {
    /// Closed geometry support, independently of extra original field interest.
    pub(super) fn selected_cells(&self) -> CellSelection {
        match self {
            Self::Native(view) => {
                let selected = view.selection();
                CellSelection {
                    faces: selected.faces.clone(),
                    spans: selected.spans.clone(),
                    nodes: selected.nodes.clone(),
                }
            },
            Self::Banked(view) => view.selection(),
        }
    }

    pub(super) fn selected_face(&self, face: u32) -> bool {
        match self {
            Self::Native(view) => view.selection().face_selected(face as usize),
            Self::Banked(view) => view.face_selected(face),
        }
    }

    pub(super) fn original_face(&self, face: u32) -> Option<u32> {
        match self {
            Self::Native(view) => view.original_face(face),
            Self::Banked(view) => view.original_face(face),
        }
    }

    pub(super) fn source_span_cell(&self, span: usize) -> Option<usize> {
        match self {
            Self::Native(view) => view.source_span_cell(span),
            Self::Banked(view) => view.source_span_cell(span),
        }
    }

    pub(super) fn source_node_cell(&self, node: u32) -> Option<SourceCell> {
        match self {
            Self::Native(view) => view.source_node_cell(node),
            Self::Banked(view) => view.source_node_cell(node).map(SourceCell::Node),
        }
    }

    /// Check the private construction's unchanged source namespace at attachment.
    pub(super) fn same_source(&self, source: &Arc<C>) -> bool {
        match self {
            Self::Native(view) => Arc::ptr_eq(view.source_view(), source),
            Self::Banked(view) => std::ptr::eq(view.source_catalog(), source.source_catalog()),
        }
    }
}
