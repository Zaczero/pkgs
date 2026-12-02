#[path = "tests/budget.rs"]
mod budget;
#[path = "tests/parity.rs"]
mod parity;
#[path = "tests/productivity.rs"]
mod productivity;
#[path = "tests/support.rs"]
mod support;

use support::*;

use crate::geometry::{
    CoordSeq, FrameDependentCaches, LineSeq, Point, Polygon, PreparedPlan, Ring, Shape,
    TopologyDomain,
};
use crate::grid::coverer::CellClass;
use crate::grid::s2::cell::Cell;
use crate::grid::s2::cellid::{CellId, Face};
use crate::grid::s2::coverer::{
    CandidateCertificate, CoverContext, CoverRule, CoverStats, Coverer, classify_one,
    productive_state, stage_children_at,
};
use crate::grid::source_query::GridSourceOwner;
