use crate::error::Result;
use crate::geometry::Shape;
use crate::geometry::publication::{
    FinishedGeometry, ProducerDrawingReceipt, StorageTarget, finish_producer_drawing,
};
use crate::geometry::space::Space;

pub(crate) struct SplitDrawing {
    pub(super) shape: Shape,
}

impl SplitDrawing {
    #[cfg(test)]
    pub(crate) fn orient_geojson(mut self) -> Result<Self> {
        if matches!(
            &self.shape,
            Shape::Polygon(_) | Shape::MultiPolygon(_) | Shape::GeometryCollection(_)
        ) {
            self.shape = self.shape.orient_polygons(false)?;
        }
        Ok(self)
    }

    pub(crate) fn finish_scalar(self, frame: Space) -> Result<FinishedGeometry> {
        finish_producer_drawing(
            ProducerDrawingReceipt::drawing(self.shape)?,
            frame,
            StorageTarget::Scalar,
        )
    }
}
