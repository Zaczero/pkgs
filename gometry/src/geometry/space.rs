//! Immutable geometric interpretation, separate from coordinate storage and CRS operations.
//!
//! Space admission establishes the coordinate domain required by the edge model.
//! Computational products belong to an interpreted value, not to this metadata.

mod admission;
mod postgis;
mod regions;
pub(crate) use admission::ReinterpretationAdmission;
pub(crate) use postgis::{admit_postgis_geography_shape, postgis_geography_writer_shape};
pub(crate) use regions::{
    DirectedRegionAdmission, PlanarRegionAdmission, SmallerRegionAdmission,
    prepare_admitted_wire_shape, validate_wire_convention_space,
};

/// Wire readers may retain inspectable invalid coordinates. Explicit Space
/// reinterpretation first admits every primitive in the target frame.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegionInput {
    Wire,
    Reinterpret,
}

/// Polygon-side convention declared by a coordinate-only wire format.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WireConvention {
    /// The directed interior lies left of every boundary.
    Left,
    /// Each shell and excluded hole selects its smaller valid surface region.
    Smaller,
    /// PostgreSQL geography's degree-coordinate frame and polygon-owned
    /// exterior-reference convention.
    PostgisGeography,
}

use crate::crs::frame::{
    Crs, Frame, FrameError, crs_operationally_equal, epochs_equal, optional_epochs_equal,
};
use crate::crs::{self, CrsError};
use crate::error::Result;
use crate::geometry::{GeometryErrorKind, GeometryKind, Shape, SharedShapeOwners};

/// The path and point-identity domain used to interpret stored coordinates.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub(crate) enum GeometryModel {
    /// Literal straight segments and coordinate-plane point identity.
    #[default]
    Planar,
    /// Periodic longitude/latitude segments with retained longitude branches.
    Chart,
    /// Minor great-circle arcs and geographic point identity.
    Spherical,
}

/// Whether an admitted value constrains the shared curve interpretation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ModelConstraint {
    /// Points constrain frame and coordinate domain but have no edge model.
    Points,
    /// Curves, areas and declared empty collections retain their model.
    Declared,
}

impl ModelConstraint {
    /// Read an existing value's construction constraint. Empty curves and
    /// declared empty collections retain a model; points are edge-neutral.
    pub(crate) fn of(shape: &Shape) -> Self {
        if matches!(shape, Shape::GeometryCollection(_)) {
            let mut owners = SharedShapeOwners::for_collections();
            collection_constraint(shape, &mut owners)
        } else {
            simple_constraint(shape)
        }
    }
}

const fn simple_constraint(shape: &Shape) -> ModelConstraint {
    match shape {
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::Empty(GeometryKind::Point | GeometryKind::MultiPoint, _) => {
            ModelConstraint::Points
        },
        Shape::Empty(..)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Extended(_) => ModelConstraint::Declared,
    }
}

fn collection_constraint(shape: &Shape, owners: &mut SharedShapeOwners) -> ModelConstraint {
    let Shape::GeometryCollection(collection) = shape else {
        return simple_constraint(shape);
    };
    let members = collection.as_slice();
    if members.is_empty() {
        return ModelConstraint::Declared;
    }
    if !owners.first_collection(members, collection.members_are_shared()) {
        // Immutable collection ownership is acyclic. The first declared curve
        // stops traversal, so a repeated completed owner contained only points.
        return ModelConstraint::Points;
    }
    if members
        .iter()
        .all(|member| collection_constraint(member, owners) == ModelConstraint::Points)
    {
        ModelConstraint::Points
    } else {
        ModelConstraint::Declared
    }
}

/// Whether admission must resolve a model for a newly constructed value.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SpaceUse {
    /// A relationship or quantity has no new geometry construction context.
    Relationship,
    /// Geometry output requires one unambiguous retained model.
    Construction,
}

/// Coordinate-compatible operands whose curve model is resolved per actual
/// pair, without selecting a construction context for an entire column.
///
/// Uniform models need no shape inspection. Only a mixed geographic pair
/// asks whether each operand contains curves, so ordinary comparisons do not
/// traverse collection owners merely to rediscover their common model.
pub(crate) struct RelationshipSpace<'a> {
    left: &'a Space,
    right: &'a Space,
}

impl<'a> RelationshipSpace<'a> {
    /// Admit coordinate references and planar/geographic domains once. A
    /// supplied snapshot also governs operational CRS-alias comparison.
    pub(crate) fn new(
        left: &'a Space,
        right: &'a Space,
        operation: &str,
        state: Option<&crs::RuntimeState>,
    ) -> Result<Self> {
        if let Some(state) = state {
            left.frame.compatible_at(&right.frame, operation, state)?;
        } else {
            left.frame.compatible(&right.frame, operation)?;
        }
        if (left.model == GeometryModel::Planar) != (right.model == GeometryModel::Planar) {
            return Err(model_mismatch(operation, left.model, right.model));
        }
        Ok(Self { left, right })
    }

    /// Select the actual pair's interpretation. Point-only operands keep their
    /// native values; selecting the curve's model affects this computation only.
    /// Two neutral point operands use the left geographic point interpretation,
    /// which does not choose a model for any newly constructed geometry.
    pub(crate) fn resolve(
        &self,
        constraints: impl FnOnce() -> (ModelConstraint, ModelConstraint),
        operation: &str,
    ) -> Result<&'a Space> {
        let model =
            resolve_relationship_model(self.left.model, self.right.model, constraints, operation)?;
        if model == self.left.model {
            return Ok(self.left);
        }
        Ok(self.right)
    }
}

/// Select a relationship's curve model after its coordinate frames are admitted.
pub(crate) fn resolve_relationship_model(
    left: GeometryModel,
    right: GeometryModel,
    constraints: impl FnOnce() -> (ModelConstraint, ModelConstraint),
    operation: &str,
) -> Result<GeometryModel> {
    if left == right {
        return Ok(left);
    }
    match constraints() {
        (ModelConstraint::Points, ModelConstraint::Declared) => Ok(right),
        (ModelConstraint::Declared | ModelConstraint::Points, ModelConstraint::Points) => Ok(left),
        (ModelConstraint::Declared, ModelConstraint::Declared) => {
            Err(model_mismatch(operation, left, right))
        },
    }
}

/// An explicit complete construction context or inference from native values.
#[derive(Clone, Debug, Default)]
pub(crate) enum SpaceRequest {
    #[default]
    Infer,
    Complete(Space),
}

impl From<Option<&Space>> for SpaceRequest {
    fn from(space: Option<&Space>) -> Self {
        space.map_or(Self::Infer, |space| Self::Complete(space.clone()))
    }
}

impl SpaceRequest {
    /// Assign first interpretation to raw coordinates; no native member needs
    /// inference or compatibility admission.
    pub(crate) fn into_raw(self) -> Space {
        match self {
            Self::Infer => Space::default(),
            Self::Complete(space) => space,
        }
    }
}

/// Model facts retained while consuming members once, before publication.
#[derive(Clone, Copy, Debug, Default)]
enum ModelResolution {
    #[default]
    Empty,
    Points(GeometryModel),
    MixedGeographicPoints,
    Declared(GeometryModel),
}

impl ModelResolution {
    fn domain(self) -> Option<bool> {
        match self {
            Self::Empty => None,
            Self::Points(model) | Self::Declared(model) => Some(model != GeometryModel::Planar),
            Self::MixedGeographicPoints => Some(true),
        }
    }

    const fn representative(self) -> Option<GeometryModel> {
        match self {
            Self::Empty => None,
            Self::Points(model) | Self::Declared(model) => Some(model),
            Self::MixedGeographicPoints => Some(GeometryModel::Chart),
        }
    }

    /// Combine facts without choosing a model for mixed geographic points.
    fn combine(self, other: Self) -> Result<Self, (GeometryModel, GeometryModel)> {
        if let (Some(left), Some(right)) = (self.domain(), other.domain())
            && left != right
        {
            return Err((
                self.representative().expect("a domain has a model"),
                other.representative().expect("a domain has a model"),
            ));
        }
        Ok(match (self, other) {
            (Self::Empty, other) | (other, Self::Empty) => other,
            (Self::Declared(left), Self::Declared(right)) if left != right => {
                return Err((left, right));
            },
            (
                Self::Declared(model),
                Self::Declared(_) | Self::Points(_) | Self::MixedGeographicPoints,
            )
            | (Self::Points(_) | Self::MixedGeographicPoints, Self::Declared(model)) => {
                Self::Declared(model)
            },
            (Self::Points(left), Self::Points(right)) if left == right => Self::Points(left),
            (
                Self::Points(_) | Self::MixedGeographicPoints,
                Self::Points(_) | Self::MixedGeographicPoints,
            ) => Self::MixedGeographicPoints,
        })
    }
}

/// Operation-local admission of one common context without mutating members.
///
/// Mixed geographic point contexts remain unresolved until a curve-bearing
/// member or explicit model determines them. No topology is prepared under a
/// provisional first-member model.
#[derive(Default)]
pub(crate) struct SpaceResolver {
    reference: Option<Frame>,
    model: ModelResolution,
}

impl SpaceResolver {
    /// Accumulate a present member, reporting its logical position on conflict.
    pub(crate) fn push(
        &mut self,
        space: &Space,
        constraint: ModelConstraint,
        index: usize,
        context: &str,
    ) -> Result<()> {
        if let Some(reference) = &self.reference {
            reference.compatible(space.frame(), context)?;
        } else {
            self.reference = Some(space.frame.clone());
        }
        let model = match constraint {
            ModelConstraint::Points => ModelResolution::Points(space.model),
            ModelConstraint::Declared => ModelResolution::Declared(space.model),
        };
        self.model = self.model.combine(model).map_err(|(left, right)| {
            model_mismatch(&format!("{context} item {index}"), left, right)
        })?;
        Ok(())
    }

    /// Move a nested construction's facts into its enclosing column before
    /// resolving either context. This preserves point ambiguity across rows.
    pub(crate) fn absorb(&mut self, other: Self, context: &str) -> Result<()> {
        if let Some(frame) = other.reference {
            if let Some(reference) = &self.reference {
                reference.compatible(&frame, context)?;
            } else {
                self.reference = Some(frame);
            }
        }
        self.model = self
            .model
            .combine(other.model)
            .map_err(|(left, right)| model_mismatch(context, left, right))?;
        Ok(())
    }

    /// Infer native context, using the format's admitted default only when no
    /// value or declared column contributed any context.
    pub(crate) fn finish_or_default(self, default: Space, context: &str) -> Result<Space> {
        if self.reference.is_none() {
            Ok(default)
        } else {
            self.finish(SpaceRequest::Infer, context)
        }
    }

    const fn resolved_model(&self) -> Option<GeometryModel> {
        match self.model {
            ModelResolution::Empty | ModelResolution::MixedGeographicPoints => None,
            ModelResolution::Points(model) | ModelResolution::Declared(model) => Some(model),
        }
    }

    /// Resolve one explicit complete interpretation or infer it from members.
    pub(crate) fn finish(self, request: SpaceRequest, context: &str) -> Result<Space> {
        if let SpaceRequest::Complete(space) = request {
            if let Some(reference) = &self.reference {
                space.frame.compatible(reference, context)?;
            }
            let model = space.model;
            if self
                .model
                .domain()
                .is_some_and(|geographic| geographic != (model != GeometryModel::Planar))
                || matches!(self.model, ModelResolution::Declared(existing) if existing != model)
            {
                return Err(model_mismatch(
                    context,
                    self.resolved_model().unwrap_or(GeometryModel::Chart),
                    model,
                ));
            }
            return Ok(space);
        }
        let model = match self.model {
            ModelResolution::Empty => GeometryModel::Planar,
            ModelResolution::Points(model) | ModelResolution::Declared(model) => model,
            ModelResolution::MixedGeographicPoints => {
                return Err(GeometryErrorKind::ModelMismatch {
                    operation: context.into(),
                    left: "chart points (supply an explicit common Space)",
                    right: "spherical points",
                }
                .into());
            },
        };
        Ok(Space {
            frame: self.reference.unwrap_or_default(),
            model,
        })
    }
}

fn model_mismatch(context: &str, left: GeometryModel, right: GeometryModel) -> crate::error::Error {
    GeometryErrorKind::ModelMismatch {
        operation: context.into(),
        left: left.name(),
        right: right.name(),
    }
    .into()
}

impl GeometryModel {
    /// Public spelling of this interpretation.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Planar => "planar",
            Self::Chart => "chart",
            Self::Spherical => "spherical",
        }
    }
}

/// Admitted CRS/epoch and edge-model interpretation of a geometry value.
///
/// Geographic models always have a geographic coordinate frame. Coordinate
/// payloads remain independent so explicit reinterpretation can share them
/// while acquiring fresh interpretation-dependent products.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Space {
    frame: Frame,
    model: GeometryModel,
}

impl Space {
    /// Restore an owning value's already-admitted metadata without CRS lookup.
    ///
    /// Unlike construction or reinterpretation, restoration retains the stored
    /// model even when its original coordinate-reference provider is unavailable.
    pub(crate) const fn restored(frame: Frame, model: GeometryModel) -> Self {
        Self { frame, model }
    }

    /// Interpret a CRS/epoch-only payload before creating its first value.
    ///
    /// Source declarations are assertions; absent metadata can be supplied by
    /// the selected complete Space. This is not admission for native values or
    /// a format that declares its own edge model.
    pub(crate) fn for_import(
        source: Frame,
        selected: Option<&Self>,
        operation: &str,
    ) -> Result<Self> {
        let Some(selected) = selected else {
            return Ok(Self::planar(source));
        };
        if let Some(actual) = source.crs_ref()
            && !match selected.crs_ref() {
                Some(expected) => crs_operationally_equal(actual, expected)?,
                None => false,
            }
        {
            return Err(FrameError::CrsMismatch {
                operation: operation.into(),
                left: selected.crs_owned(),
                right: source.crs_owned(),
            }
            .into());
        }
        if let Some(actual) = source.epoch()
            && !selected
                .epoch()
                .is_some_and(|expected| epochs_equal(actual, expected))
        {
            return Err(FrameError::EpochMismatch {
                operation: operation.into(),
                left: selected.epoch(),
                right: source.epoch(),
            }
            .into());
        }
        Ok(selected.clone())
    }

    /// Admit a raw coordinate-plane context from its CRS and epoch fields.
    pub(crate) fn new_planar(crs: Option<Crs>, epoch: Option<f64>) -> Result<Self> {
        Ok(Self::planar(Frame::new(crs, epoch)?))
    }

    /// Interpret admitted coordinates as literal coordinate-plane geometry.
    ///
    /// This is infallible because planar interpretation imposes no additional
    /// CRS-domain requirement on an already admitted coordinate frame.
    pub(crate) const fn planar(frame: Frame) -> Self {
        Self {
            frame,
            model: GeometryModel::Planar,
        }
    }

    /// Admit a complete interpretation without transforming coordinates.
    pub(crate) fn new(frame: Frame, model: GeometryModel) -> Result<Self> {
        if model == GeometryModel::Planar {
            return Ok(Self::planar(frame));
        }
        let Some(definition) = frame.crs_str() else {
            return Err(CrsError::invalid(
                "chart and spherical geometry models require a geographic CRS",
            ));
        };
        if crs::info(definition)?.geographic_frame().is_none() {
            return Err(CrsError::invalid(
                "chart and spherical geometry models require a geographic CRS",
            ));
        }
        Ok(Self { frame, model })
    }

    /// Coordinate reference metadata, independent of the curve model.
    pub(crate) const fn frame(&self) -> &Frame {
        &self.frame
    }

    /// Admitted path and point-identity model.
    pub(crate) const fn model(&self) -> GeometryModel {
        self.model
    }

    /// CRS label retained by this interpreted value.
    pub(crate) const fn crs_ref(&self) -> Option<&Crs> {
        self.frame.crs_ref()
    }

    /// Borrow the retained CRS definition for coordinate-reference operations.
    pub(crate) fn crs_str(&self) -> Option<&str> {
        self.frame.crs_str()
    }

    /// Clone the retained CRS label for a newly owned context.
    pub(crate) fn crs_owned(&self) -> Option<Crs> {
        self.frame.crs_owned()
    }

    /// Observation epoch, independent of the edge model.
    pub(crate) const fn epoch(&self) -> Option<f64> {
        self.frame.epoch()
    }

    /// Whether this is the unreferenced coordinate-plane context.
    pub(crate) fn is_unreferenced(&self) -> bool {
        self.frame == Frame::None
    }

    /// Resolve compatible curve-bearing operands, retaining the left CRS label.
    ///
    /// Operational frame compatibility does not erase an edge-model difference.
    /// Point-neutral admission belongs to the operation that knows the operand
    /// kinds; it must not use this curve-bearing rule for that distinct purpose.
    pub(crate) fn compatible(&self, other: &Self, operation: &str) -> Result<Self> {
        let frame = self.frame.compatible(&other.frame, operation)?;
        if self.model != other.model {
            return Err(GeometryErrorKind::ModelMismatch {
                operation: operation.into(),
                left: self.model.name(),
                right: other.model.name(),
            }
            .into());
        }
        Ok(Self {
            frame,
            model: self.model,
        })
    }

    /// Require lossless stored identity, without normalizing CRS aliases or
    /// neutral geographic points. A container returning values under one Space
    /// must retain the exact metadata each inserted value originally carried.
    pub(crate) fn check_stored_identity(&self, other: &Self, operation: &str) -> Result<()> {
        if self.crs_ref() != other.crs_ref() {
            return Err(FrameError::CrsMismatch {
                operation: operation.into(),
                left: self.crs_owned(),
                right: other.crs_owned(),
            }
            .into());
        }
        if !optional_epochs_equal(self.epoch(), other.epoch()) {
            return Err(FrameError::EpochMismatch {
                operation: operation.into(),
                left: self.epoch(),
                right: other.epoch(),
            }
            .into());
        }
        if self.model != other.model {
            return Err(model_mismatch(operation, self.model, other.model));
        }
        Ok(())
    }

    /// Compare point operands without selecting a result edge model.
    ///
    /// Geographic chart and spherical points share location identity. Planar
    /// coordinates retain their separate domain, even under a geographic CRS.
    pub(crate) fn compatible_points(&self, other: &Self, operation: &str) -> Result<()> {
        self.frame.compatible(&other.frame, operation)?;
        if (self.model == GeometryModel::Planar) != (other.model == GeometryModel::Planar) {
            return Err(model_mismatch(operation, self.model, other.model));
        }
        Ok(())
    }

    /// Admit two operands with their actual kind constraints and result scope.
    ///
    /// Geographic points are neutral beside a curve. Two differently labelled
    /// geographic point models can be compared, but cannot choose a new
    /// construction model without explicit caller alignment.
    pub(crate) fn resolve_pair(
        &self,
        left_constraint: ModelConstraint,
        other: &Self,
        right_constraint: ModelConstraint,
        purpose: SpaceUse,
        operation: &str,
    ) -> Result<Self> {
        if matches!(purpose, SpaceUse::Relationship) {
            let relationship = RelationshipSpace::new(self, other, operation, None)?;
            let selected =
                relationship.resolve(|| (left_constraint, right_constraint), operation)?;
            return Ok(Self {
                frame: self.frame.clone(),
                model: selected.model,
            });
        }
        let mut resolver = SpaceResolver::default();
        resolver.push(self, left_constraint, 0, operation)?;
        resolver.push(other, right_constraint, 1, operation)?;
        resolver.finish(SpaceRequest::Infer, operation)
    }
}

impl std::hash::Hash for Space {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.frame.crs_ref().hash(state);
        self.frame
            .epoch()
            .map(crate::geometry::canonical_f64_bits)
            .hash(state);
        self.model.hash(state);
    }
}

#[cfg(test)]
mod tests;
