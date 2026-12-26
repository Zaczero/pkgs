//! Python bindings for the Gres PostgreSQL driver.
#![feature(
    ascii_char,
    integer_casts,
    iter_array_chunks,
    once_cell_try,
    portable_simd
)]
use pyo3::prelude::*;
mod array;
mod auth;
mod batch;
mod bindings;
mod blocking;
mod buffer;
mod bytea;
mod catalog;
mod columnar;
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
mod quote;
mod range;
mod rows;
mod session;
mod startup;
mod statements;
mod supervisor;
mod sync_pool;
mod temporal;
mod tls;
mod transaction;
mod transport;
mod value_protocol;
mod wire;

#[pymodule(name = "_lib")]
fn gres_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<listener::Notification>()?;
    m.add_class::<listener::Subscription>()?;
    m.add_class::<bindings::BatchSlots>()?;
    m.add_class::<json::JsonDecoder>()?;
    m.add_function(wrap_pyfunction!(bindings::sql_summary, m)?)?;
    m.add_class::<batch::PackedGroup>()?;
    m.add_function(wrap_pyfunction!(batch::pack_group, m)?)?;
    m.add_function(wrap_pyfunction!(batch::pack_group_sync, m)?)?;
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
    m.add_class::<query::RowSignature>()?;
    m.add_class::<literal::LiteralTargets>()?;
    m.add_class::<literal::LiteralChecks>()?;
    m.add_class::<literal::Deferred>()?;
    m.add_class::<query::WirePlan>()?;
    m.add_class::<pool::PoolGate>()?;
    m.add_class::<pool::PoolSlot>()?;
    m.add_class::<blocking::Resolved>()?;
    m.add_class::<blocking::DeadlineTimer>()?;
    m.add_function(wrap_pyfunction!(blocking::drive_sync, m)?)?;
    m.add_function(wrap_pyfunction!(blocking::enable_deferred_refcount, m)?)?;
    m.add_class::<sync_pool::SessionTemplate>()?;
    m.add_class::<sync_pool::SyncPoolCore>()?;
    m.add_class::<portal::Portal>()?;
    m.add_function(wrap_pyfunction!(columnar::null_column, m)?)?;
    m.add_function(wrap_pyfunction!(ewkb::empty_ewkb, m)?)?;
    m.add_function(wrap_pyfunction!(columnar::points::first_srid, m)?)?;
    m.add_function(wrap_pyfunction!(columnar::points::point_column, m)?)?;
    m.add_function(wrap_pyfunction!(columnar::interop::parent_selection, m)?)?;
    m.add_class::<columnar::records::RecordTypes>()?;
    m.add_class::<columnar::ArrowLayout>()?;
    m.add_class::<columnar::ArrowPortal>()?;
    m.add_class::<prepared::PreparedStatement>()?;
    m.add_class::<prepared::SyncPreparedStatement>()?;
    m.add_class::<prepared::SyncConnFlags>()?;
    m.add_class::<prepared::Continuation>()?;
    m.add_function(wrap_pyfunction!(prepared::prepared_statement, m)?)?;
    m.add_function(wrap_pyfunction!(prepared::sync_prepared_statement, m)?)?;
    m.add_class::<projection::RowBatch>()?;
    m.add_class::<projection::Projection>()?;
    m.add_class::<projection::RowChecks>()?;
    m.add_class::<copy::CopyOutput>()?;
    m.add_class::<copy::CopyInput>()?;
    m.add_class::<copy::CopyTarget>()?;
    m.add_class::<copy::CopyEncoder>()?;
    m.add_class::<copy::RowEncoder>()?;
    m.add_class::<copy::EncodedBatch>()?;
    m.add_class::<transaction::TransactionControl>()?;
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
