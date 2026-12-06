//! Python bindings for the Gres PostgreSQL driver.
#![feature(once_cell_try, iter_array_chunks)]
use pyo3::prelude::*;
mod array;
mod auth;
mod batch;
mod bindings;
mod buffer;
mod bytea;
mod catalog;
mod columnar;
mod completion;
mod composite;
mod copy;
mod ewkb;
mod failure;
mod geometric;
mod json;
mod listener;
mod literal;
mod metrics;
mod numeric;
mod pgvector;
mod pool;
mod portal;
mod prepared;
mod projection;
mod provider;
mod pull;
mod query;
mod range;
mod rows;
mod session;
mod startup;
mod statements;
mod supervisor;
mod temporal;
mod tls;
mod transport;
mod value_protocol;
mod wire;

#[pymodule(name = "_lib")]
fn gres_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Legacy CPython subinterpreters can reach module execution despite the import
    // machinery's default isolation checks. Only the main interpreter (ID 0) may
    // initialize PyO3's static class and object caches or start Python callbacks.
    // SAFETY: module execution has an attached thread state and its interpreter is live.
    let interpreter =
        unsafe { pyo3::ffi::PyInterpreterState_GetID(pyo3::ffi::PyInterpreterState_Get()) };
    if interpreter < 0 {
        return Err(PyErr::fetch(m.py()));
    }
    if interpreter != 0 {
        return Err(pyo3::exceptions::PyImportError::new_err(
            "Gres requires the main Python interpreter; subinterpreters are not supported",
        ));
    }
    m.add_class::<listener::Notification>()?;
    m.add_class::<listener::Subscription>()?;
    m.add_class::<bindings::BatchSlots>()?;
    m.add_function(wrap_pyfunction!(bindings::sql_summary, m)?)?;
    m.add_class::<batch::PackedGroup>()?;
    m.add_function(wrap_pyfunction!(batch::pack_group, m)?)?;
    m.add_function(wrap_pyfunction!(batch::row_count, m)?)?;
    m.add_function(wrap_pyfunction!(rows::registered_object, m)?)?;
    m.add_class::<composite::RecordCodec>()?;
    m.add_class::<range::RangeCodec>()?;
    m.add_class::<catalog::Entry>()?;
    m.add_class::<catalog::TypeIo>()?;
    m.add_class::<array::ArrayElement>()?;
    m.add_class::<array::ArrayCodec>()?;
    m.add_function(wrap_pyfunction!(array::array_dimensions, m)?)?;
    m.add_function(wrap_pyfunction!(array::array_to_list, m)?)?;
    m.add_class::<ewkb::EwkbGeometry>()?;
    m.add_class::<ewkb::EwkbGeography>()?;
    m.add_class::<bindings::Origins>()?;
    m.add_class::<query::Description>()?;
    m.add_class::<literal::LiteralTargets>()?;
    m.add_class::<literal::LiteralChecks>()?;
    m.add_class::<literal::Deferred>()?;
    m.add_class::<query::WirePlan>()?;
    m.add_class::<pool::PoolGate>()?;
    m.add_class::<pool::PoolSlot>()?;
    m.add_class::<portal::Portal>()?;
    m.add_function(wrap_pyfunction!(columnar::null_column, m)?)?;
    m.add_function(wrap_pyfunction!(columnar::points::point_column, m)?)?;
    m.add_function(wrap_pyfunction!(columnar::interop::parent_selection, m)?)?;
    m.add_class::<columnar::records::RecordTypes>()?;
    m.add_class::<columnar::ArrowLayout>()?;
    m.add_class::<columnar::ArrowPortal>()?;
    m.add_class::<prepared::PreparedStatement>()?;
    m.add_class::<prepared::Continuation>()?;
    m.add_function(wrap_pyfunction!(prepared::prepared_statement, m)?)?;
    m.add_class::<projection::RowBatch>()?;
    m.add_class::<projection::Projection>()?;
    m.add_class::<projection::RowChecks>()?;
    m.add_class::<copy::CopyOutput>()?;
    m.add_class::<copy::CopyInput>()?;
    m.add_class::<copy::CopyTarget>()?;
    m.add_class::<copy::CopyEncoder>()?;
    m.add_class::<copy::RowEncoder>()?;
    m.add_class::<copy::EncodedBatch>()?;
    m.add_class::<completion::Completion>()?;
    m.add_class::<pgvector::SparseVector>()?;
    geometric::register(m)?;
    pyo3::types::PySequence::register::<geometric::PgPath>(m.py())?;
    pyo3::types::PySequence::register::<geometric::PgPolygon>(m.py())?;
    m.add_class::<pgvector::Vector>()?;
    m.add_class::<pgvector::HalfVector>()?;
    pyo3::types::PySequence::register::<pgvector::Vector>(m.py())?;
    pyo3::types::PySequence::register::<pgvector::HalfVector>(m.py())?;
    m.add_class::<rows::bits::BitString>()?;
    pyo3::types::PySequence::register::<rows::bits::BitString>(m.py())?;
    m.add_class::<temporal::date::PgDate>()?;
    m.add_class::<temporal::time::PgTime>()?;
    m.add_class::<temporal::timestamp::PgTimestamp>()?;
    m.add_class::<temporal::interval::Interval>()?;
    m.add_class::<transport::TcpOptions>()?;
    m.add_class::<tls::Tls>()?;
    m.add_class::<provider::CredentialReply>()?;
    m.add_class::<startup::Parameters>()?;
    m.add_class::<startup::Route>()?;
    m.add_class::<supervisor::SessionHandle>()
}
