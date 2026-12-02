use super::{
    CoordSeq, ExpansionBudget, LineSeq, Point, Polygon, Result, SegmentPlacement, Shape,
    normalized_line, segmentize_points_budgeted,
};

/// Length-preserving lifts of the [`CoordSeq`] editors above. Each rebuilds
/// every column with the same vertex count, so a `LineSeq`'s "at least two
/// vertices" invariant carries through and no call site re-checks it. A
/// transform that can drop vertices is not here — it goes through
/// [`LineSeq::try_new`].
impl LineSeq {
    pub(crate) fn try_map_xy_with<E>(
        &self,
        op: impl FnMut(f64, f64) -> Result<(f64, f64), E>,
    ) -> Result<Self, E>
    where
        E: From<crate::error::Error>,
    {
        self.as_coords().try_map_xy_with(op).map(Self::from_proven)
    }

    pub(crate) fn quantize(&self, precision: i32) -> Result<Self> {
        Ok(Self::from_proven(self.as_coords().quantize(precision)?))
    }

    pub(crate) fn force_2d(&self) -> Result<Self> {
        Ok(Self::from_proven(self.as_coords().force_2d()?))
    }

    pub(crate) fn reversed(&self) -> Result<Self> {
        Ok(Self::from_proven(self.as_coords().reversed()?))
    }

    /// The canonical presentation of this line (see
    /// [`crate::geometry::constructive::ring::normalized_line`]) — a rotation
    /// and/or reversal, so the vertex count is unchanged.
    pub(crate) fn normalized(&self) -> Result<Self> {
        Ok(Self::from_proven(normalized_line(self.as_coords())?))
    }

    /// Densification and segmentization only insert vertices between existing
    /// ones, so the result is at least as long as the input.
    pub(crate) fn densify(
        &self,
        fraction: f64,
        placement: &SegmentPlacement<'_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        crate::geometry::densify_points_budgeted_with_placement(self, fraction, placement, budget)
            .map(Self::from_proven)
    }

    pub(crate) fn segmentize(
        &self,
        max_segment_length: f64,
        placement: &SegmentPlacement<'_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        segmentize_points_budgeted(self, max_segment_length, placement, budget)
            .map(Self::from_proven)
    }
}

impl Shape {
    pub fn map_points<F>(&self, transform: &F) -> Result<Self>
    where
        F: Fn(Point) -> Result<Point> + ?Sized,
    {
        match self {
            Self::Point(point) => Ok(Self::Point(transform(*point)?)),
            Self::MultiPoint(points) => Ok(Self::MultiPoint(points.try_map_values(transform)?)),
            Self::LineString(points) => Ok(Self::LineString(LineSeq::from_proven(
                points.as_coords().try_map_points(transform)?,
            ))),
            Self::MultiLineString(lines) => {
                let values = lines
                    .as_slice()
                    .iter()
                    .map(|line| {
                        line.as_coords()
                            .try_map_points(transform)
                            .map(LineSeq::from_proven)
                    })
                    .collect::<Result<Vec<_>, crate::error::Error>>()?;
                let axes = values
                    .first()
                    .map_or_else(|| lines.axes(), |line| line.axes());
                Ok(Self::MultiLineString(lines.try_with_values(axes, values)?))
            },
            Self::Polygon(polygon) => Ok(Self::Polygon(polygon.map_points(transform)?)),
            Self::MultiPolygon(polygons) => {
                let values = polygons
                    .as_slice()
                    .iter()
                    .map(|polygon| polygon.map_points(transform))
                    .collect::<Result<Vec<_>, _>>()?;
                let axes = values
                    .first()
                    .map_or_else(|| polygons.axes(), Polygon::axes);
                Ok(Self::MultiPolygon(polygons.try_with_values(axes, values)?))
            },
            Self::GeometryCollection(geometries) => Ok(Self::GeometryCollection(
                geometries.try_map_members(|geometry| geometry.map_points(transform))?,
            )),
            Self::Empty(..) => Ok(self.clone()),
            Self::Extended(extended) => match extended.parts() {
                crate::geometry::ExtendedParts::Coords(coords) => {
                    crate::geometry::ExtendedShape::from_coords(
                        extended.kind(),
                        coords.try_map_points(transform)?,
                    )
                },
                crate::geometry::ExtendedParts::Members(members) => {
                    crate::geometry::ExtendedShape::from_members(
                        extended.kind(),
                        extended.axes(),
                        members
                            .iter()
                            .map(|member| member.map_points(transform))
                            .collect::<Result<Vec<_>>>()?,
                    )
                },
            },
        }
    }
}

impl Shape {
    /// Apply `transform` to every coordinate chain, identifying ring ownership,
    /// keeping the structure; `None` from the transform reuses the
    /// original chain (cheap column clone, no re-materialization).
    pub(crate) fn map_chains(
        &self,
        transform: &mut impl FnMut(&CoordSeq, bool) -> Result<Option<CoordSeq>>,
    ) -> Result<Self> {
        Ok(match self {
            Self::Point(_) | Self::MultiPoint(_) | Self::Empty(..) => self.clone(),
            Self::LineString(points) => Self::LineString(
                transform(points, false)?.map_or_else(|| points.clone(), LineSeq::from_proven),
            ),
            Self::MultiLineString(lines) => {
                Self::MultiLineString(lines.try_map_values(lines.axes(), |line| {
                    Ok::<_, crate::error::Error>(
                        transform(line, false)?.map_or_else(|| line.clone(), LineSeq::from_proven),
                    )
                })?)
            },
            Self::Polygon(polygon) => Self::Polygon(polygon.map_ring_seqs(|ring| {
                Ok(transform(ring, true)?.unwrap_or_else(|| ring.clone()))
            })?),
            Self::MultiPolygon(polygons) => {
                Self::MultiPolygon(polygons.try_map_values(polygons.axes(), |polygon| {
                    polygon.map_ring_seqs(|ring| {
                        Ok(transform(ring, true)?.unwrap_or_else(|| ring.clone()))
                    })
                })?)
            },
            Self::GeometryCollection(geometries) => Self::GeometryCollection(
                geometries.try_map_members(|geometry| geometry.map_chains(transform))?,
            ),
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        })
    }
}
