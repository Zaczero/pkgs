use super::model::{QNodeFans, QRotation};
use super::{
    ChartPole, ChartSpan, ChartSpanId, CutChart, ExactChartPoint, ExactRational, ExactSign,
    GeographicFrame, GeometryErrorKind, Ordering, QComponentId, QCutIndex, QDart, QDartId,
    QFaceChart, QLocalFace, QLocalFaceId, QNodeId, QPortId, QuotientFaces, ResourceError, Result,
    try_sort_by_with_work,
};
use crate::collections::try_partition_point;
use crate::geometry::graph::DartIncidence;
use crate::geometry::topology::{vector_cross_with_work, vector_difference_with_work};
use crate::work::{Unmetered, Work};

impl QuotientFaces {
    pub(in crate::geometry::topology) fn build(
        frame: GeographicFrame,
        chart_data: CutChart,
    ) -> Result<Self> {
        Self::build_with_work(frame, chart_data, &mut Unmetered)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "Q IDs and outgoing CSR offsets are created together from checked source spans"
    )]
    pub(in crate::geometry::topology::q) fn build_with_work(
        frame: GeographicFrame,
        chart_data: CutChart,
        work: &mut impl Work,
    ) -> Result<Self> {
        work.charge_product_into_error(chart_data.nodes.len(), 8)?;
        work.charge_product_into_error(chart_data.spans.len(), 3)?;
        let mut union_find = UnionFind::new(chart_data.nodes.len());
        let mut degree = vec![0_usize; chart_data.nodes.len()];
        let mut face_span = vec![false; chart_data.spans.len()];
        for span in &chart_data.spans {
            work.charge_into_error(1)?;
            if is_collapsed_pole_span(frame, &chart_data, span)? {
                continue;
            }
            face_span[span.id.0 as usize] = true;
            for node in span.nodes {
                let index = node.0 as usize;
                degree[index] = degree[index]
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
            union_find.union_with_work(span.nodes[0].0 as usize, span.nodes[1].0 as usize, work)?;
        }

        let mut root_components = vec![None; chart_data.nodes.len()];
        let mut node_components = Vec::with_capacity(chart_data.nodes.len());
        let mut component_count = 0_usize;
        for node in 0..chart_data.nodes.len() {
            let root = union_find.find_with_work(node, work)?;
            let component = if let Some(component) = root_components[root] {
                component
            } else {
                let component = QComponentId(
                    u32::try_from(component_count).map_err(|_| ResourceError::SizeOverflow)?,
                );
                component_count = component_count
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
                root_components[root] = Some(component);
                component
            };
            node_components.push(component);
        }

        let face_span_count = face_span.iter().filter(|&&keep| keep).count();
        let dart_count = face_span_count
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        // Only face-bearing spans issue darts. Keep the admitted ID range for
        // pair creation, fan scattering and face seeds.
        let dart_limit = u32::try_from(dart_count).map_err(|_| ResourceError::SizeOverflow)?;
        let dart_ids = || (0..dart_limit).map(QDartId);
        work.charge_product_into_error(dart_count, 5)?;
        let mut darts = Vec::with_capacity(dart_count);
        let mut span_darts = vec![None; chart_data.spans.len()];
        let mut forward_ids = dart_ids().step_by(2);
        for span in &chart_data.spans {
            work.charge_into_error(1)?;
            if !face_span[span.id.0 as usize] {
                continue;
            }
            let forward = forward_ids
                .next()
                .expect("each retained span has an admitted dart pair");
            darts.push(QDart {
                span: span.id,
                from_port: span.ports[0],
                to_port: span.ports[1],
                from_node: span.nodes[0],
                to_node: span.nodes[1],
            });
            darts.push(QDart {
                span: span.id,
                from_port: span.ports[1],
                to_port: span.ports[0],
                from_node: span.nodes[1],
                to_node: span.nodes[0],
            });
            span_darts[span.id.0 as usize] = Some(forward);
        }

        let mut fans = DartIncidence::from_degrees(
            &degree,
            dart_limit,
            dart_ids()
                .zip(&darts)
                .rev()
                .map(|(id, dart)| (dart.from_node.0, id)),
            QDartId(0),
        )?;
        let mut dart_positions = vec![0_usize; darts.len()];
        fans.try_for_each_row_mut(|row| {
            try_sort_by_with_work(row, work, |left, right, work| {
                compare_q_darts_with_work(chart_data.face_chart(), &darts, *left, *right, work)
            })?;
            for (position, dart) in row.iter().enumerate() {
                dart_positions[dart.0 as usize] = position;
            }
            Ok(())
        })?;

        let rotation = QRotation::new(&darts, &fans, &dart_positions);
        let mut dart_faces = vec![None; darts.len()];
        let mut local_faces = Vec::new();
        for seed in dart_ids() {
            let seed_index = seed.0 as usize;
            if dart_faces[seed_index].is_some() {
                continue;
            }
            let face = QLocalFaceId(
                u32::try_from(local_faces.len()).map_err(|_| ResourceError::SizeOverflow)?,
            );
            let component = node_components[darts[seed_index].from_node.0 as usize];
            let mut current = seed;
            loop {
                work.charge_into_error(1)?;
                let current_index = current.0 as usize;
                if let Some(previous) = dart_faces[current_index] {
                    if current == seed && previous == face {
                        break;
                    }
                    return Err(GeometryErrorKind::Invalid(
                        "an exact Q face walk reached a dart from another walk".into(),
                    )
                    .into());
                }
                dart_faces[current_index] = Some(face);
                current = rotation.checked_left_successor(current).ok_or_else(|| {
                    GeometryErrorKind::Invalid("an exact Q dart has no successor in its fan".into())
                })?;
                if current == seed {
                    if dart_faces[current.0 as usize] != Some(face) {
                        return Err(GeometryErrorKind::Invalid(
                            "an exact Q face walk did not close at its seed".into(),
                        )
                        .into());
                    }
                    break;
                }
            }
            local_faces.push(QLocalFace { component });
        }
        let dart_faces = dart_faces
            .into_iter()
            .map(|face| {
                face.ok_or_else(|| {
                    GeometryErrorKind::Invalid("an exact Q dart has no local face".into()).into()
                })
            })
            .collect::<Result<Vec<_>>>()?;

        // Forward and reverse darts were issued together in span order.
        let span_local_faces = span_darts
            .iter()
            .map(|dart| {
                dart.map(|forward| {
                    [
                        dart_faces[forward.0 as usize],
                        dart_faces[(forward.0 ^ 1) as usize],
                    ]
                })
            })
            .collect();
        work.charge_product_into_error(component_count, 4)?;
        work.charge_product_into_error(degree.len(), 1)?;
        work.charge_product_into_error(face_span.len(), 1)?;
        work.charge_product_into_error(local_faces.len(), 1)?;
        validate_spherical_components(
            component_count,
            &chart_data.spans,
            &face_span,
            &node_components,
            &degree,
            &local_faces,
        )?;
        let cut_index = QCutIndex::build(
            frame,
            chart_data.face_chart(),
            &node_components,
            component_count,
            &darts,
            &fans,
            &dart_faces,
            &local_faces,
            work,
        )?;

        let cut = chart_data.cut;
        let cut_east = chart_data.cut_east;
        Ok(Self {
            cut,
            cut_east,
            ports: chart_data.ports,
            nodes: chart_data.nodes,
            node_ports: chart_data.node_ports,
            spans: chart_data.spans,
            darts,
            span_darts,
            fans,
            dart_positions,
            dart_faces,
            local_faces,
            node_components,
            span_local_faces,
            source_edge_ports: chart_data.source_edge_ports,
            source_point_ports: chart_data.source_point_ports,
            cut_index,
        })
    }
}

pub(in crate::geometry::topology::q) struct UnionFind {
    pub(in crate::geometry::topology::q) parent: Vec<usize>,
    pub(in crate::geometry::topology::q) size: Vec<usize>,
}

impl UnionFind {
    pub(in crate::geometry::topology::q) fn new(count: usize) -> Self {
        Self {
            parent: (0..count).collect(),
            size: vec![1; count],
        }
    }

    pub(in crate::geometry::topology::q) fn find(&mut self, node: usize) -> usize {
        self.find_with_work(node, &mut Unmetered)
            .expect("unmetered union-find")
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "union-find IDs are admitted from the exact component and local-face counts"
    )]
    pub(super) fn find_with_work(
        &mut self,
        mut node: usize,
        work: &mut impl Work,
    ) -> Result<usize> {
        work.charge_into_error(1)?;
        while self.parent[node] != node {
            work.charge_into_error(1)?;
            self.parent[node] = self.parent[self.parent[node]];
            node = self.parent[node];
        }
        Ok(node)
    }

    pub(in crate::geometry::topology::q) fn union(&mut self, left: usize, right: usize) {
        self.union_with_work(left, right, &mut Unmetered)
            .expect("unmetered union-find");
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "union-find roots are produced by find over the same admitted arrays"
    )]
    pub(super) fn union_with_work(
        &mut self,
        left: usize,
        right: usize,
        work: &mut impl Work,
    ) -> Result<()> {
        let (mut left, mut right) = (
            self.find_with_work(left, work)?,
            self.find_with_work(right, work)?,
        );
        if left != right {
            if self.size[left] < self.size[right] {
                std::mem::swap(&mut left, &mut right);
            }
            self.parent[right] = left;
            self.size[left] = self.size[left].wrapping_add(self.size[right]);
        }
        Ok(())
    }
}

pub(in crate::geometry::topology::q) fn is_collapsed_pole_span(
    frame: GeographicFrame,
    chart: &CutChart,
    span: &ChartSpan,
) -> Result<bool> {
    if span.nodes[0] != span.nodes[1] {
        return Ok(false);
    }
    let node = chart
        .nodes
        .get(span.nodes[0].0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown node".into()))?;
    let Some(pole) = node.pole else {
        return Ok(false);
    };
    let latitude = ExactRational::from_f64(frame.chart_pole_latitude(pole));
    let start = chart
        .ports
        .get(span.ports[0].0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown start port".into()))?;
    let end = chart
        .ports
        .get(span.ports[1].0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown end port".into()))?;
    Ok(start.point.y.try_cmp(&latitude)?.is_eq() && end.point.y.try_cmp(&latitude)?.is_eq())
}

#[cfg(test)]
pub(in crate::geometry::topology::q) fn compare_q_darts(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    left: QDartId,
    right: QDartId,
) -> Result<Ordering> {
    compare_q_darts_with_work(chart, darts, left, right, &mut Unmetered)
}

fn compare_q_darts_with_work(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    left: QDartId,
    right: QDartId,
    work: &mut impl Work,
) -> Result<Ordering> {
    let order = compare_q_darts_with_points_and_work(chart, darts, left, right, work, |port_id| {
        chart
            .ports
            .get(port_id.0 as usize)
            .map(|port| &port.point)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q dart has an unknown port".into()).into())
    })?;
    if !order.is_eq() {
        return Ok(order);
    }
    let left = darts
        .get(left.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan references an unknown dart".into()))?;
    let right = darts
        .get(right.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan references an unknown dart".into()))?;
    let left_origin = chart
        .ports
        .get(left.from_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q dart has an unknown origin port".into()))?;
    let left_target = chart
        .ports
        .get(left.to_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q dart has an unknown target port".into()))?;
    let right_origin = chart
        .ports
        .get(right.from_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q dart has an unknown origin port".into()))?;
    let right_target = chart
        .ports
        .get(right.to_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q dart has an unknown target port".into()))?;
    let node = chart
        .nodes
        .get(left.from_node.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan has an unknown node".into()))?;
    let (left_ray, right_ray) = if node.pole.is_some() {
        (
            pole_tangent_ray(&left_origin.point, &left_target.point)?,
            pole_tangent_ray(&right_origin.point, &right_target.point)?,
        )
    } else {
        (
            vector_difference_with_work(&left_origin.point, &left_target.point, work)?,
            vector_difference_with_work(&right_origin.point, &right_target.point, work)?,
        )
    };
    Err(coincident_q_ray_error(
        left.from_node,
        left.span,
        right.span,
        &left_ray,
        &right_ray,
    ))
}

fn compare_q_darts_with_points_and_work<'point>(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    left: QDartId,
    right: QDartId,
    work: &mut impl Work,
    mut point_for_port: impl FnMut(QPortId) -> Result<&'point ExactChartPoint>,
) -> Result<Ordering> {
    work.charge_into_error(1)?;
    let left = darts
        .get(left.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan references an unknown dart".into()))?;
    let right = darts
        .get(right.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan references an unknown dart".into()))?;
    if left.from_node != right.from_node {
        return Err(GeometryErrorKind::Invalid(
            "Q fan comparator received rays from different nodes".into(),
        )
        .into());
    }
    let node = chart
        .nodes
        .get(left.from_node.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q fan has an unknown node".into()))?;
    let left_origin = point_for_port(left.from_port)?;
    let left_target = point_for_port(left.to_port)?;
    let right_origin = point_for_port(right.from_port)?;
    let right_target = point_for_port(right.to_port)?;

    if let Some(pole) = node.pole {
        let left_longitude = canonical_pole_longitude(chart, &left_origin.x)?;
        let right_longitude = canonical_pole_longitude(chart, &right_origin.x)?;
        let longitude_order = compare_pole_meridians(pole, left_longitude, right_longitude)?;
        if !longitude_order.is_eq() {
            return Ok(longitude_order);
        }
        let left_ray = pole_tangent_ray(left_origin, left_target)?;
        let right_ray = pole_tangent_ray(right_origin, right_target)?;
        return compare_pole_tangent_rays(pole, &left_ray, &right_ray);
    }

    let left_ray = vector_difference_with_work(left_origin, left_target, work)?;
    let right_ray = vector_difference_with_work(right_origin, right_target, work)?;
    compare_exact_rays_with_work(&left_ray, &right_ray, work)
}

pub(in crate::geometry::topology::q) fn coincident_q_ray_error(
    node: QNodeId,
    left_span: ChartSpanId,
    right_span: ChartSpanId,
    left_ray: &(ExactRational, ExactRational),
    right_ray: &(ExactRational, ExactRational),
) -> crate::error::Error {
    GeometryErrorKind::Invalid(
        format!(
            "Q spans {left_span:?} and {right_span:?} leave node {node:?} with coincident tangent rays {left_ray:?} and {right_ray:?}"
        )
        .into(),
    )
    .into()
}

pub(in crate::geometry::topology::q) fn compare_exact_rays_allow_equal(
    left: &(ExactRational, ExactRational),
    right: &(ExactRational, ExactRational),
) -> Result<Ordering> {
    compare_exact_rays_with_work(left, right, &mut Unmetered)
}

fn compare_exact_rays_with_work(
    left: &(ExactRational, ExactRational),
    right: &(ExactRational, ExactRational),
    work: &mut impl Work,
) -> Result<Ordering> {
    work.charge_into_error(1)?;
    let half_order = exact_ray_half(left).cmp(&exact_ray_half(right));
    if !half_order.is_eq() {
        return Ok(half_order);
    }
    match vector_cross_with_work(left, right, work)?.sign() {
        ExactSign::Positive => Ok(Ordering::Less),
        ExactSign::Negative => Ok(Ordering::Greater),
        ExactSign::Zero => Ok(Ordering::Equal),
    }
}

pub(in crate::geometry::topology::q) fn exact_ray_half(ray: &(ExactRational, ExactRational)) -> u8 {
    u8::from(
        !(ray.1.sign() == ExactSign::Positive
            || (ray.1.is_zero() && ray.0.sign() != ExactSign::Negative)),
    )
}

pub(in crate::geometry::topology::q) fn pole_tangent_ray(
    origin: &ExactChartPoint,
    target: &ExactChartPoint,
) -> Result<(ExactRational, ExactRational)> {
    let dx = target.x.try_subtract(&origin.x)?;
    let latitude_delta = target.y.try_subtract(&origin.y)?;
    let absolute_latitude_delta = if latitude_delta.sign() == ExactSign::Negative {
        ExactRational::zero().try_subtract(&latitude_delta)?
    } else {
        latitude_delta
    };
    let dy = ExactRational::zero().try_subtract(&absolute_latitude_delta)?;
    Ok((dx, dy))
}

fn compare_q_dart_to_direction_with_work(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    dart: QDartId,
    direction: &(ExactRational, ExactRational),
    work: &mut impl Work,
) -> Result<Ordering> {
    let dart = darts.get(dart.0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q direction references an unknown dart".into())
    })?;
    let node = chart.nodes.get(dart.from_node.0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q direction references an unknown node".into())
    })?;
    if node.pole.is_some() {
        return Err(GeometryErrorKind::Invalid(
            "a planar direction cannot order a pole fan".into(),
        )
        .into());
    }
    let origin = chart
        .ports
        .get(dart.from_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q direction has no origin port".into()))?;
    let target = chart
        .ports
        .get(dart.to_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q direction has no target port".into()))?;
    compare_exact_rays_with_work(
        &vector_difference_with_work(&origin.point, &target.point, work)?,
        direction,
        work,
    )
}

pub(in crate::geometry::topology::q) fn face_in_direction(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    fans: QNodeFans<'_>,
    dart_faces: &[QLocalFaceId],
    node: QNodeId,
    direction: &(ExactRational, ExactRational),
) -> Result<QLocalFaceId> {
    face_in_direction_with_work(
        chart,
        darts,
        fans,
        dart_faces,
        node,
        direction,
        &mut Unmetered,
    )
}

pub(super) fn face_in_direction_with_work(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    fans: QNodeFans<'_>,
    dart_faces: &[QLocalFaceId],
    node: QNodeId,
    direction: &(ExactRational, ExactRational),
    work: &mut impl Work,
) -> Result<QLocalFaceId> {
    face_in_direction_limit(
        chart,
        darts,
        fans,
        dart_faces,
        node,
        direction,
        Ordering::Equal,
        work,
    )
}

/// Cut-ray face in the chart-west limit, including a cut-aligned source span.
///
/// The north ray tilts counterclockwise and the south ray clockwise. This
/// symbolic side survives encoded cut contacts without a coordinate epsilon.
pub(in crate::geometry::topology::q) fn face_west_of_cut_with_work(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    fans: QNodeFans<'_>,
    dart_faces: &[QLocalFaceId],
    node: QNodeId,
    north: bool,
    work: &mut impl Work,
) -> Result<QLocalFaceId> {
    let direction = (
        ExactRational::zero(),
        ExactRational::from_f64(if north { 1.0 } else { -1.0 }),
    );
    face_in_direction_limit(
        chart,
        darts,
        fans,
        dart_faces,
        node,
        &direction,
        if north {
            Ordering::Greater
        } else {
            Ordering::Less
        },
        work,
    )
}

/// The last dart before the boundary, wrapping to the last ray at angle zero.
fn preceding_dart(fan: &[QDartId], boundary: usize) -> Option<QDartId> {
    let (prefix, _) = fan.split_at(boundary);
    prefix.last().or_else(|| fan.last()).copied()
}

fn face_in_direction_limit(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    fans: QNodeFans<'_>,
    dart_faces: &[QLocalFaceId],
    node: QNodeId,
    direction: &(ExactRational, ExactRational),
    limit: Ordering,
    work: &mut impl Work,
) -> Result<QLocalFaceId> {
    let fan = fans.get_row(node.0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q face query references an unknown node".into())
    })?;
    if fan.is_empty() {
        return Err(
            GeometryErrorKind::Invalid("Q face query reached an isolated node".into()).into(),
        );
    }
    let boundary = try_partition_point(fan, |&dart| {
        work.charge_into_error(1)?;
        match compare_q_dart_to_direction_with_work(chart, darts, dart, direction, work)? {
            Ordering::Less => Ok(true),
            Ordering::Greater => Ok(false),
            Ordering::Equal if limit == Ordering::Equal => Err(GeometryErrorKind::Invalid(
                "Q face germ overlaps an exact source span".into(),
            )
            .into()),
            Ordering::Equal => Ok(limit == Ordering::Greater),
        }
    })?;
    let dart = preceding_dart(fan, boundary)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q face query found no dart face".into()))?;
    dart_faces
        .get(dart.0 as usize)
        .copied()
        .ok_or_else(|| GeometryErrorKind::Invalid("Q face query found no dart face".into()).into())
}

/// Both cut banks use the west meridian when ordering departures at a pole.
fn canonical_pole_longitude<'a>(
    chart: QFaceChart<'a>,
    longitude: &'a ExactRational,
) -> Result<&'a ExactRational> {
    if longitude.try_cmp(chart.cut_east)?.is_eq() {
        Ok(chart.cut)
    } else {
        Ok(longitude)
    }
}

fn pole_departure_before_west_cut(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    dart: QDartId,
) -> Result<bool> {
    let dart = darts
        .get(dart.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("pole fan references an unknown dart".into()))?;
    let node = chart
        .nodes
        .get(dart.from_node.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("pole fan references an unknown node".into()))?;
    let pole = node.pole.ok_or_else(|| {
        GeometryErrorKind::Invalid("pole fan query reached an ordinary node".into())
    })?;
    let origin = chart
        .ports
        .get(dart.from_port.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("pole dart has no origin port".into()))?;
    let longitude = canonical_pole_longitude(chart, &origin.point.x)?;
    let order = compare_pole_meridians(pole, longitude, chart.cut)?;
    if !order.is_eq() {
        return Ok(order.is_lt());
    }
    // The meridian limit precedes the complete north-pole group, and follows
    // the complete south-pole group because its circular order is reversed.
    Ok(pole == ChartPole::South)
}

pub(in crate::geometry::topology::q) fn compare_pole_meridians(
    pole: ChartPole,
    left: &ExactRational,
    right: &ExactRational,
) -> Result<Ordering> {
    let order = left.try_cmp(right)?;
    Ok(if pole == ChartPole::South {
        order.reverse()
    } else {
        order
    })
}

/// The south-pole quotient reverses the complete circular order, including
/// the tangent tie within one meridian.
pub(in crate::geometry::topology::q) fn compare_pole_tangent_rays(
    pole: ChartPole,
    left: &(ExactRational, ExactRational),
    right: &(ExactRational, ExactRational),
) -> Result<Ordering> {
    let order = compare_exact_rays_allow_equal(left, right)?;
    Ok(if pole == ChartPole::South {
        order.reverse()
    } else {
        order
    })
}

pub(in crate::geometry::topology::q) fn face_west_of_cut_at_pole(
    chart: QFaceChart<'_>,
    darts: &[QDart],
    fans: QNodeFans<'_>,
    dart_faces: &[QLocalFaceId],
    node: QNodeId,
) -> Result<QLocalFaceId> {
    let fan = fans.get_row(node.0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("pole query references an unknown node".into())
    })?;
    if fan.is_empty() {
        return Err(
            GeometryErrorKind::Invalid("pole query reached an isolated pole".into()).into(),
        );
    }
    let boundary = try_partition_point(fan, |&dart| {
        pole_departure_before_west_cut(chart, darts, dart)
    })?;
    let dart = preceding_dart(fan, boundary)
        .ok_or_else(|| GeometryErrorKind::Invalid("pole query found no incident face".into()))?;
    dart_faces.get(dart.0 as usize).copied().ok_or_else(|| {
        GeometryErrorKind::Invalid("pole query found no incident face".into()).into()
    })
}

#[expect(
    clippy::indexing_slicing,
    reason = "component IDs are dense ordinals used to index the parallel Euler counts"
)]
pub(in crate::geometry::topology::q) fn validate_spherical_components(
    component_count: usize,
    spans: &[ChartSpan],
    face_spans: &[bool],
    node_components: &[QComponentId],
    degrees: &[usize],
    faces: &[QLocalFace],
) -> Result<()> {
    let mut vertices = vec![0_usize; component_count];
    let mut edges = vec![0_usize; component_count];
    let mut face_counts = vec![0_usize; component_count];
    for (node, &degree) in degrees.iter().enumerate() {
        if degree != 0 {
            let component = node_components[node].0 as usize;
            vertices[component] = vertices[component]
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
        }
    }
    for (span, &is_face_span) in spans.iter().zip(face_spans) {
        if is_face_span {
            let component = node_components[span.nodes[0].0 as usize].0 as usize;
            edges[component] = edges[component]
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
        }
    }
    for face in faces {
        let component = face.component.0 as usize;
        face_counts[component] = face_counts[component]
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
    }
    for component in 0..component_count {
        if edges[component] == 0 {
            continue;
        }
        let euler = vertices[component]
            .checked_add(face_counts[component])
            .and_then(|count| count.checked_sub(edges[component]));
        if euler != Some(2) {
            return Err(GeometryErrorKind::Invalid(
                "an exact geographic quotient component is not spherical".into(),
            )
            .into());
        }
    }
    Ok(())
}
