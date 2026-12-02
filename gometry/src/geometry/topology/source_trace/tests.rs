//! Source-lineage behavior over shared row windows and retained vertex images.

use super::*;
use crate::geometry::ordinates::{RootId, SourceParameterUncertainty};
use crate::work::Unmetered;

fn request(root: u32, parameter: ExactRational) -> RootRequest {
    RootRequest::new_with_work(RootId::from_index(root), parameter, &mut Unmetered).unwrap()
}

#[test]
fn shared_vertex_requests_are_expanded_once_across_incident_walks() {
    let mut work = Unmetered;
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    let shared = request(2, zero.clone());
    let traces = SourceTrace::from_network_rows(
        vec![vec![RootRange::whole(RootId::from_index(0))], vec![
            RootRange::whole(RootId::from_index(1)),
        ]],
        vec![vec![0, 1], vec![1, 2]],
        &[Vec::new(), vec![shared.clone()], Vec::new()],
        &mut work,
    )
    .unwrap();
    let mut requests = Vec::new();
    let mut visited = std::collections::BTreeSet::new();
    traces[0]
        .append_unique_requests_at_parameter(
            0,
            &TraceParameter::Retained(&one),
            &mut requests,
            &mut visited,
            &mut work,
        )
        .unwrap();
    traces[1]
        .append_unique_requests_at_parameter(
            0,
            &TraceParameter::Retained(&zero),
            &mut requests,
            &mut visited,
            &mut work,
        )
        .unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.contains(&request(0, one)));
    assert!(requests.contains(&request(1, zero.clone())));
    assert_eq!(requests.iter().filter(|value| **value == shared).count(), 1);

    let interior = traces[1]
        .requests_at(0, &ExactRational::from_f64(0.5), &mut work)
        .unwrap();
    assert_eq!(interior, [request(1, ExactRational::from_f64(0.5))]);
}

#[test]
fn trace_windows_distinguish_edge_support_from_endpoint_only_donors() {
    let mut work = Unmetered;
    let zero = ExactRational::zero();
    let half = ExactRational::from_f64(0.5);
    let one = ExactRational::one();
    let start = request(6, zero.clone());
    let end = request(7, zero.clone());
    let traces = SourceTrace::from_network_rows(
        vec![
            vec![RootRange::whole(RootId::from_index(0))],
            vec![RootRange::whole(RootId::from_index(1))],
            Vec::new(),
        ],
        vec![vec![0, 1], vec![1, 2], vec![2, 3]],
        &[Vec::new(), Vec::new(), vec![start.clone()], vec![
            end.clone(),
        ]],
        &mut work,
    )
    .unwrap();
    assert_eq!(traces[1].requests_at(0, &half, &mut work).unwrap(), [
        request(1, half.clone())
    ]);
    assert_eq!(
        traces[1].request_support_at(0, &half, &mut work).unwrap(),
        (true, false)
    );
    assert_eq!(
        traces[2].request_support_at(0, &zero, &mut work).unwrap(),
        (true, true)
    );
    assert_eq!(
        traces[2].request_support_at(0, &half, &mut work).unwrap(),
        (false, false)
    );
    assert_eq!(
        traces[2].request_support_at(0, &one, &mut work).unwrap(),
        (true, true)
    );
    assert_eq!(traces[2].requests_at(0, &zero, &mut work).unwrap(), [start]);
    assert!(
        traces[2]
            .requests_at(0, &half, &mut work)
            .unwrap()
            .is_empty()
    );
    assert_eq!(traces[2].requests_at(0, &one, &mut work).unwrap(), [end]);
}

#[test]
fn composition_preserves_uncertainty_without_projecting_vertex_only_donors() {
    let mut work = Unmetered;
    let zero = ExactRational::zero();
    let half = ExactRational::from_f64(0.5);
    let original = RootRequest::projected_with_work(
        RootId::from_index(3),
        zero.clone(),
        SourceParameterUncertainty::Unqualified,
        &mut work,
    )
    .unwrap();
    let trace = SourceTrace::from_network_rows(
        vec![Vec::new()],
        vec![vec![0, 1]],
        &[vec![original.clone()], Vec::new()],
        &mut work,
    )
    .unwrap()
    .pop()
    .unwrap();
    let retained = trace
        .compose_edge_parameters(
            std::iter::once((
                0,
                TraceParameter::Retained(&zero),
                TraceParameter::Retained(&half),
            )),
            &mut work,
        )
        .unwrap();
    assert_eq!(retained.requests_at(0, &zero, &mut work).unwrap(), [
        original
    ]);
    assert!(
        retained
            .requests_at(0, &half, &mut work)
            .unwrap()
            .is_empty()
    );

    let projected = trace
        .compose_edge_parameters(
            std::iter::once((
                0,
                TraceParameter::Projected(&zero),
                TraceParameter::Retained(&half),
            )),
            &mut work,
        )
        .unwrap();
    assert!(
        projected
            .requests_at(0, &zero, &mut work)
            .unwrap()
            .is_empty()
    );
}
