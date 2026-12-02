//! Coordinates, field rows, and sampler images owned by one mapped assignment.
//!
//! A port binds a coordinate, a field row, and optionally a separately proved
//! incidence station. Appending and restoring a port preserve that alignment.

use std::cell::Cell;

use super::{
    ConversionPrecision, CoordinateAxes, PlanePublication, Point, PositioningQuality,
    RegionMapping, RegionSource, RequestRowInput, SpanImage, SpanSample, map_sites_with_geometry,
    source_location,
};
use crate::error::Result;

/// Prefixes retained by a valid incumbent before optional sample insertion.
///
/// Refinement only appends coordinates and field rows and inserts references
/// into span images. Removing references to later ports restores the admitted
/// assignment without cloning its geometry or its original requests. Already
/// charged generation remains spent when a provisional assignment is discarded.
pub(super) struct ImageCheckpoint {
    ports: usize,
    rows: usize,
    positioning: PositioningQuality,
}

/// Target assignment retained unchanged across phase-local mapping loans.
pub(super) struct RegionImage<P = Point> {
    /// Frame qualification survives the phase-local mapper borrow.
    pub(super) native_world_frame: bool,
    /// Source node ordinals underlying the initial coordinate and field rows.
    pub(super) live: Vec<u32>,
    /// Each coordinate row has a physical field row and an incidence ID.
    points: Vec<P>,
    /// Original and generated field rows; aliases may share an existing row.
    requests: Vec<RequestRowInput>,
    /// Field request row for each port. Multiple gauge ports may share a row.
    physical: Vec<usize>,
    /// Physical incidence IDs when independent rows describe one proved station.
    incidence: Option<Vec<usize>>,
    /// Canonical forward images shared by output and scaffold.
    images: Vec<Option<SpanImage>>,
    /// Axes requested for the published fields.
    pub(super) axes: CoordinateAxes,
    /// Rooting belongs to this admitted assignment, including optional refinement.
    pub(super) publication: Option<PlanePublication>,
    /// Source-placement evidence from this same image and all its observations.
    pub(super) positioning: PositioningQuality,
    /// Genuine node bindings and unresolved original intent in this current view.
    pub(super) original_intents: source_location::OriginalGeometryIntents,
    /// Initial native-prefix publication was charged on this unchanged image.
    pub(super) initial_publication_charged: bool,
}

impl<P> RegionImage<P> {
    /// Stable incidence IDs in current record-port order.
    pub(super) fn incidence(&self) -> &[usize] {
        self.incidence.as_deref().unwrap_or(&self.physical)
    }

    /// Issue a coordinate port with its existing field row and optional station.
    pub(super) fn append_port(&mut self, point: P, row: usize, station: Option<usize>) -> usize {
        debug_assert!(row < self.requests.len());
        let port = self.points.len();
        self.points.push(point);
        if let Some(ids) = &mut self.incidence {
            ids.push(station.unwrap_or(row));
        } else if let Some(station) = station {
            let mut ids = self.physical.clone();
            ids.push(station);
            self.incidence = Some(ids);
        }
        self.physical.push(row);
        port
    }

    /// Retain a sample with its own field requests, even at a shared station.
    pub(super) fn append_sample(
        &mut self,
        point: P,
        row: RequestRowInput,
        station: Option<usize>,
    ) -> usize {
        let ordinal = self.requests.len();
        self.requests.push(row);
        self.append_port(point, ordinal, station)
    }

    /// Read the field row corresponding to an already issued coordinate port.
    #[expect(
        clippy::indexing_slicing,
        reason = "each coordinate port has a field row in this same image"
    )]
    pub(super) fn field_row(&self, port: usize) -> usize {
        self.physical[port]
    }

    /// Read all coordinates in issued port order without exposing mutable storage.
    pub(super) fn points(&self) -> &[P] {
        &self.points
    }

    /// Read the coordinate of a port issued by this image and not retired.
    #[expect(
        clippy::indexing_slicing,
        reason = "published walks and samples name live ports of this image"
    )]
    pub(super) fn point(&self, port: usize) -> &P {
        &self.points[port]
    }

    /// Field row ordinals in coordinate port order.
    pub(super) fn field_rows(&self) -> &[usize] {
        &self.physical
    }

    /// Whether any station IDs are carried independently from field row identity.
    pub(super) const fn has_explicit_stations(&self) -> bool {
        self.incidence.is_some()
    }

    /// Read the incidence station of an already issued port.
    #[expect(
        clippy::indexing_slicing,
        reason = "every live port has an incidence station"
    )]
    pub(super) fn station(&self, port: usize) -> usize {
        self.incidence()[port]
    }

    /// Every field request row in physical order, including generated samples.
    pub(super) fn request_rows(&self) -> &[RequestRowInput] {
        &self.requests
    }

    /// Read a physical field request row issued by this image.
    #[expect(
        clippy::indexing_slicing,
        reason = "the field row was issued by this image"
    )]
    pub(super) fn request_row(&self, row: usize) -> &RequestRowInput {
        &self.requests[row]
    }

    /// Read the requests of an issued port, including an alias of an existing row.
    pub(super) fn port_request_row(&self, port: usize) -> &RequestRowInput {
        self.request_row(self.field_row(port))
    }

    /// Edit a fixture's issued request row without changing row identity.
    #[cfg(test)]
    pub(super) fn request_row_mut(&mut self, row: usize) -> &mut RequestRowInput {
        &mut self.requests[row]
    }

    /// Span slots in source order, including source spans not yet imaged.
    pub(super) fn span_images(&self) -> &[Option<SpanImage>] {
        &self.images
    }

    /// Read the current image of a source span, if it has been staged.
    #[expect(
        clippy::indexing_slicing,
        reason = "one slot is reserved per span of the issuing source"
    )]
    pub(super) fn span(&self, span: usize) -> Option<&SpanImage> {
        self.images[span].as_ref()
    }

    /// Find a staged image when an ordinal may come from a different source.
    /// An out-of-range ordinal and an unstaged slot both lack a current sampler.
    pub(super) fn find_span(&self, span: usize) -> Option<&SpanImage> {
        self.images.get(span).and_then(Option::as_ref)
    }

    /// Remove an image while refining its samples; the caller restores its slot
    /// on success or discards the unqualified assignment on failure.
    pub(super) fn take_span(&mut self, span: usize) -> Option<SpanImage> {
        self.span_slot_mut(span).take()
    }

    /// Publish the complete sampler image to its source span's slot.
    pub(super) fn store_span(&mut self, span: usize, image: SpanImage) {
        *self.span_slot_mut(span) = Some(image);
    }

    /// Borrow a fixture's staged span for positional or source-control changes.
    #[cfg(test)]
    pub(super) fn span_mut(&mut self, span: usize) -> Option<&mut SpanImage> {
        self.span_slot_mut(span).as_mut()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "one slot is reserved per span of the issuing source"
    )]
    fn span_slot_mut(&mut self, span: usize) -> &mut Option<SpanImage> {
        &mut self.images[span]
    }

    /// Capture this image's coordinate and field tails before optional insertion.
    pub(super) fn checkpoint(&self) -> ImageCheckpoint {
        ImageCheckpoint {
            ports: self.points.len(),
            rows: self.requests.len(),
            positioning: self.positioning.clone(),
        }
    }

    /// Restore the same literal assignment that passed before optional insertion.
    pub(super) fn restore(&mut self, checkpoint: ImageCheckpoint) -> Result<()> {
        self.original_intents.retire_ports(checkpoint.ports)?;
        self.points.truncate(checkpoint.ports);
        self.physical.truncate(checkpoint.ports);
        if let Some(ids) = &mut self.incidence {
            ids.truncate(checkpoint.ports);
        }
        self.requests.truncate(checkpoint.rows);
        self.positioning = checkpoint.positioning;
        for image in self.images.iter_mut().flatten() {
            image
                .samples
                .retain(|sample| sample.port < checkpoint.ports);
        }
        Ok(())
    }

    /// Traverse one record per geometric station, retaining gauge endpoints.
    #[expect(
        clippy::indexing_slicing,
        reason = "samples name issued ports in the image's incidence and field columns"
    )]
    pub(super) fn geometry_samples<'a>(
        &'a self,
        span: &'a SpanImage,
    ) -> impl DoubleEndedIterator<Item = &'a SpanSample> {
        span.samples.iter().filter(|sample| {
            self.incidence
                .as_ref()
                .is_none_or(|ids| ids[sample.port] == self.field_row(sample.port))
        })
    }

    /// Every proof chord and its actual remaining source sampler limits.
    pub(super) fn geometry_pairs<'a>(
        &'a self,
        span: &'a SpanImage,
    ) -> impl Iterator<Item = [&'a SpanSample; 2]> {
        let mut samples = self.geometry_samples(span);
        let mut previous = samples.next();
        std::iter::from_fn(move || {
            let first = previous?;
            let last = samples.next()?;
            previous = Some(last);
            Some([first, last])
        })
    }

    /// Map the original live sites and initialize their shared request columns.
    pub(super) fn map_sites<C: RegionSource, G: RegionMapping<Position = P>>(
        complex: &C,
        live: Vec<u32>,
        requests: Vec<RequestRowInput>,
        axes: CoordinateAxes,
        geometry: G,
        precision: &ConversionPrecision,
    ) -> Result<Self, G::Error> {
        let positioning = Cell::new(PositioningQuality::default());
        let points = map_sites_with_geometry(complex, &live, geometry, precision, &positioning)?;
        let native_world_frame = geometry.native_world_frame();
        let physical = (0..live.len()).collect();
        Ok(Self {
            native_world_frame,
            live,
            points,
            requests,
            physical,
            incidence: None,
            images: std::iter::repeat_with(|| None)
                .take(complex.span_count())
                .collect(),
            axes,
            publication: None,
            positioning: positioning.into_inner(),
            original_intents: source_location::OriginalGeometryIntents::default(),
            initial_publication_charged: false,
        })
    }
}
