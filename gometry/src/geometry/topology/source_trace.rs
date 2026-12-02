//! Original edge eligibility and endpoint-only requests across iterative output.
//!
//! Traces share an immutable row frame. A walk retains its edge window and
//! written-vertex references; projection composes edge donors without acquiring
//! the incident vertex-only donors.

mod parameter;
pub(in crate::geometry) use parameter::TraceParameter;

use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::ordinates::{
    RequestRowId, RootRange, RootRequest, TraceRows, TraceRowsBuilder,
};
use crate::geometry::tessellation::exact::ExactRational;
use crate::work::Work;

mod rows;
use rows::SourceTraceRows;

#[cfg(test)]
mod tests;

/// Source eligibility for each edge and retained endpoint image of one walk.
pub(in crate::geometry) struct SourceTrace {
    rows: SourceTraceRows,
    samples: Vec<VertexSample>,
}

impl SourceTrace {
    /// Bind several output walks to one immutable edge and vertex-request frame.
    ///
    /// Edge rows are concatenated in walk order. Vertex IDs index
    /// `node_requests`; aliases share one sample row rather than copying all
    /// incident original donors into every adjacent edge. Samples remain
    /// endpoint-only and cannot acquire interior eligibility through projection.
    pub(in crate::geometry) fn from_network_rows(
        edge_rows: Vec<Vec<RootRange>>,
        walks: Vec<Vec<u32>>,
        node_requests: &[Vec<RootRequest>],
        work: &mut impl Work,
    ) -> Result<Vec<Self>> {
        let mut rows = TraceRowsBuilder::new(work)?;
        for row in edge_rows {
            rows.push_row(row, work)?;
        }
        let mut request_rows = vec![None; node_requests.len()];
        let mut sample_count = 0_usize;
        for (slot, requests) in request_rows.iter_mut().zip(node_requests) {
            if requests.is_empty() {
                continue;
            }
            let ranges = requests
                .iter()
                .map(|request| request.point_range_with_work(ExactRational::zero(), work))
                .collect::<Result<Vec<_>>>()?;
            rows.push_sample_row(ranges, work)?;
            *slot = Some(RequestRowId::from_index(sample_count)?);
            sample_count = sample_count.wrapping_add(1);
        }
        let frame = std::sync::Arc::new(rows.finish(work)?);
        let mut traces = Vec::with_capacity(walks.len());
        let mut first_edge = 0_usize;
        for vertices in walks {
            let edge_count = vertices
                .len()
                .checked_sub(1)
                .filter(|&count| count != 0)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "source trace network walk requires at least one edge".into(),
                    )
                })?;
            let end = first_edge
                .checked_add(edge_count)
                .ok_or(ResourceError::SizeOverflow)?;
            let mut samples = Vec::with_capacity(vertices.len());
            for (written_vertex, node) in vertices.into_iter().enumerate() {
                let row = request_rows.get(node as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid("source trace network vertex is unknown".into())
                })?;
                if let Some(request_row) = row {
                    samples.push(VertexSample {
                        written_vertex,
                        request_row: *request_row,
                    });
                }
            }
            traces.push(Self {
                rows: SourceTraceRows::window(std::sync::Arc::clone(&frame), first_edge..end)?,
                samples,
            });
            first_edge = end;
        }
        if first_edge != frame.edge_count() {
            return Err(GeometryErrorKind::Invalid(
                "source trace network walks omit edge rows".into(),
            )
            .into());
        }
        Ok(traces)
    }

    pub(in crate::geometry) fn from_edge_rows(
        edge_rows: impl IntoIterator<Item = Vec<RootRange>>,
        work: &mut impl Work,
    ) -> Result<Self> {
        let mut rows = TraceRowsBuilder::new(work)?;
        for row in edge_rows {
            work.charge_into_error(1)?;
            rows.push_row(row, work)?;
        }
        Ok(Self {
            rows: rows.finish(work)?.into(),
            samples: Vec::new(),
        })
    }

    pub(in crate::geometry) const fn edge_count(&self) -> usize {
        self.rows.edge_count()
    }

    pub(in crate::geometry) fn requests_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Vec<RootRequest>> {
        let mut requests = Vec::new();
        self.append_requests_at(edge, local, &mut requests, work)?;
        Ok(requests)
    }

    /// Report source presence and whether it is restricted to this site.
    ///
    /// Vertex samples have nonempty request rows by construction. They grant
    /// endpoint support without granting donors to the intervening edge.
    #[cfg(test)]
    pub(in crate::geometry::topology) fn request_support_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(bool, bool)> {
        let (has_edge, edge_point_only) = self.rows.request_support_at(edge, local, work)?;
        let mut has_request = has_edge;
        for _ in self.endpoint_samples(edge, local) {
            work.charge_into_error(1)?;
            has_request = true;
        }
        Ok((has_request, has_request && (!has_edge || edge_point_only)))
    }

    pub(in crate::geometry) fn append_requests_at(
        &self,
        edge: usize,
        local: &ExactRational,
        requests: &mut Vec<RootRequest>,
        work: &mut impl Work,
    ) -> Result<usize> {
        let start = requests.len();
        self.rows.append_requests_at(edge, local, requests, work)?;
        self.append_endpoint_samples(edge, local, requests, None, work)?;
        Ok(requests.len().wrapping_sub(start))
    }

    fn endpoint_samples(
        &self,
        edge: usize,
        local: &ExactRational,
    ) -> impl Iterator<Item = &VertexSample> {
        let vertex = if local.is_zero() {
            Some(edge)
        } else if local.is_one() {
            Some(edge.wrapping_add(1))
        } else {
            None
        };
        let first = vertex.map_or(self.samples.len(), |vertex| {
            self.samples
                .partition_point(|sample| sample.written_vertex < vertex)
        });
        self.samples
            .split_at(first)
            .1
            .iter()
            .take_while(move |sample| Some(sample.written_vertex) == vertex)
    }

    fn append_endpoint_samples(
        &self,
        edge: usize,
        local: &ExactRational,
        requests: &mut Vec<RootRequest>,
        mut visited: Option<&mut std::collections::BTreeSet<(usize, usize)>>,
        work: &mut impl Work,
    ) -> Result<()> {
        for sample in self.endpoint_samples(edge, local) {
            let key = self.rows.sample_identity(sample.request_row.index());
            if visited.as_mut().is_some_and(|visited| !visited.insert(key)) {
                continue;
            }
            requests.extend(
                self.rows
                    .sample_requests_at(sample.request_row.index(), work)?,
            );
        }
        Ok(())
    }

    /// Append requests while expanding each shared vertex row once per live site.
    ///
    /// Clear `visited` for each canonical site and keep all participating traces
    /// borrowed until that site's requests are complete. The keys identify
    /// process-local immutable rows, not persistent source identities.
    pub(in crate::geometry) fn append_unique_requests_at_parameter<
        T: std::borrow::Borrow<ExactRational>,
    >(
        &self,
        edge: usize,
        local: &TraceParameter<T>,
        requests: &mut Vec<RootRequest>,
        visited: &mut std::collections::BTreeSet<(usize, usize)>,
        work: &mut impl Work,
    ) -> Result<usize> {
        if !local.is_retained() {
            return self.append_requests_at_parameter(edge, local, requests, work);
        }
        let start = requests.len();
        self.rows
            .append_requests_at(edge, local.parameter(), requests, work)?;
        self.append_endpoint_samples(edge, local.parameter(), requests, Some(visited), work)?;
        Ok(requests.len().wrapping_sub(start))
    }

    /// Append one exact producer site's requests with its projection meaning.
    pub(in crate::geometry) fn append_requests_at_parameter<
        T: std::borrow::Borrow<ExactRational>,
    >(
        &self,
        edge: usize,
        local: &TraceParameter<T>,
        requests: &mut Vec<RootRequest>,
        work: &mut impl Work,
    ) -> Result<usize> {
        if local.is_retained() {
            return self.append_requests_at(edge, local.parameter(), requests, work);
        }
        let start = requests.len();
        for range in self.rows.row(edge)? {
            if let Some(request) = local.request_at(range, work)? {
                requests.push(request);
            }
        }
        Ok(requests.len().wrapping_sub(start))
    }

    pub(in crate::geometry) fn compose_edges(
        &self,
        slices: &[(usize, ExactRational, ExactRational)],
        work: &mut impl Work,
    ) -> Result<Self> {
        self.compose_edge_parameters(
            slices.iter().map(|(edge, start, end)| {
                (
                    *edge,
                    TraceParameter::Retained(start),
                    TraceParameter::Retained(end),
                )
            }),
            work,
        )
    }

    /// Compose actual edge donors without copying vertex-only sample rows.
    ///
    /// A network publisher binds complete vertex requests separately through
    /// `from_network_rows`; this operation preserves each edge's own eligibility,
    /// endpoint provenance and inherited parameter uncertainty.
    pub(in crate::geometry) fn append_edge_ranges<T: std::borrow::Borrow<ExactRational>>(
        &self,
        edge: usize,
        start: &TraceParameter<T>,
        end: &TraceParameter<T>,
        output: &mut Vec<RootRange>,
        work: &mut impl Work,
    ) -> Result<()> {
        let parents = self.rows.row(edge)?;
        output.reserve(parents.len());
        for parent in parents {
            start.append_composed(end, parent, output, work)?;
        }
        Ok(())
    }

    /// Compose producer slices without discarding endpoint-image provenance.
    ///
    /// Exact local projections retain inherited uncertainty and cannot inherit
    /// point-only donors merely by clamping to zero or one.
    pub(in crate::geometry) fn compose_edge_parameters<'a>(
        &self,
        slices: impl Iterator<
            Item = (
                usize,
                TraceParameter<&'a ExactRational>,
                TraceParameter<&'a ExactRational>,
            ),
        >,
        work: &mut impl Work,
    ) -> Result<Self> {
        let edge_count = self.rows.edge_count();
        if self.samples.is_empty() {
            let mut rows = TraceRowsBuilder::new(work)?;
            for (edge, start, end) in slices {
                work.charge_into_error(1)?;
                if edge >= edge_count {
                    return Err(GeometryErrorKind::Invalid(
                        "source trace slice references an unknown edge".into(),
                    )
                    .into());
                }
                let parents = self.rows.row(edge)?;
                let mut row = Vec::with_capacity(parents.len());
                for parent in parents {
                    start.append_composed(&end, parent, &mut row, work)?;
                }
                rows.push_row(row, work)?;
            }
            return Ok(Self {
                rows: rows.finish(work)?.into(),
                samples: Vec::new(),
            });
        }
        let vertex_count = edge_count
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(vertex_count).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut requests_by_vertex = vec![Vec::<RootRequest>::new(); vertex_count];
        for sample in &self.samples {
            work.charge_into_error(1)?;
            let requests = self
                .rows
                .sample_requests_at(sample.request_row.index(), work)?;
            let vertex_requests = requests_by_vertex
                .get_mut(sample.written_vertex)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "source sample is outside its retained line trace".into(),
                    )
                })?;
            work.charge_into_error(
                u64::try_from(requests.len()).map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            vertex_requests.extend(requests);
        }

        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let mut rows = TraceRowsBuilder::new(work)?;
        for (edge, start, end) in slices {
            work.charge_into_error(1)?;
            if edge >= edge_count {
                return Err(GeometryErrorKind::Invalid(
                    "source trace slice references an unknown edge".into(),
                )
                .into());
            }
            let parents = self.rows.row(edge)?;
            let start_requests = requests_by_vertex.get(edge).ok_or_else(|| {
                GeometryErrorKind::Invalid("source trace start vertex is unknown".into())
            })?;
            let end_vertex = edge.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            let end_requests = requests_by_vertex.get(end_vertex).ok_or_else(|| {
                GeometryErrorKind::Invalid("source trace end vertex is unknown".into())
            })?;
            let row_capacity = parents
                .len()
                .checked_add(start_requests.len())
                .and_then(|capacity| capacity.checked_add(end_requests.len()))
                .ok_or(ResourceError::SizeOverflow)?;
            work.charge_into_error(
                u64::try_from(row_capacity).map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            let mut row = Vec::with_capacity(row_capacity);
            for parent in parents {
                work.charge_into_error(1)?;
                start.append_composed(&end, parent, &mut row, work)?;
            }
            for (local, producer) in [(&start, &zero), (&end, &one)] {
                if !local.is_retained() {
                    continue;
                }
                let requests = if local.parameter().is_zero() {
                    start_requests
                } else if local.parameter().is_one() {
                    end_requests
                } else {
                    continue;
                };
                for request in requests {
                    work.charge_into_error(1)?;
                    row.push(
                        request.point_range_with_work(producer.try_clone_with_work(work)?, work)?,
                    );
                }
            }
            rows.push_row(row, work)?;
        }
        Ok(Self {
            rows: rows.finish(work)?.into(),
            samples: Vec::new(),
        })
    }
}

/// One written vertex's endpoint-only row in the trace's shared frame.
struct VertexSample {
    written_vertex: usize,
    request_row: RequestRowId,
}
