//! Parse-only type probes. Parameter OIDs retain domain identity; result OIDs and typmods describe storage.
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use pyo3::prelude::*;

use super::Destination;
use crate::catalog::{Catalog, Entry};
use crate::failure::Failure;
use crate::query::{self, Boundary, ResultMode, Statement};
use crate::wire::Wire;

#[derive(PartialEq, Eq)]
pub(super) struct Identity {
    pub(super) declared: u32,
    pub(super) base: u32,
    modifier: i32,
}
struct Probe {
    sql: String,
    types: Vec<Identity>,
}
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct LiteralTargets {
    probes: Arc<[Probe]>,
    pub(super) arrays: HashMap<u32, crate::array::ArrayElement>,
    pub(super) types: Arc<[(Destination, bool)]>,
    pub(super) embeddings: HashMap<String, (u32, String)>,
    pub(super) destinations: HashMap<u32, Entry>,
}
async fn inspect(
    wire: &mut Wire,
    sql: &str,
    boundary: Boundary,
    count: usize,
) -> Result<Vec<Identity>, Failure> {
    let d = query::describe(
        wire,
        Statement::Unnamed(sql),
        ResultMode::Rows { named: false },
        boundary,
    )
    .await?;
    if d.params.len() != count || d.layout.oids.len() != count {
        if boundary == Boundary::Dependent {
            query::end_description(wire).await?;
        }
        return Err(Failure::Shape(
            "literal type expression did not describe one destination",
        ));
    }
    Ok(d.params
        .iter()
        .copied()
        .zip(d.layout.oids.iter().copied())
        .zip(d.layout.typmods.iter().copied())
        .map(|((declared, base), modifier)| Identity {
            declared,
            base,
            modifier,
        })
        .collect())
}
impl LiteralTargets {
    const GROUP: usize = 256;
    pub(crate) async fn resolve(
        wire: &mut Wire,
        types: Arc<[(Destination, bool)]>,
        catalog: &mut Catalog,
        affine: bool,
    ) -> Result<Self, Failure> {
        // Resolve the extension once per literal graph. Fully qualified names survive search_path
        // changes; check the expected OID during Parse and again before executing the user query.
        let embeddings = if types
            .iter()
            .any(|(d, _)| matches!(d, Destination::Embedding(_)))
        {
            crate::catalog::embedding_types(wire, affine).await?
        } else {
            HashMap::new()
        };
        let mut probes = Vec::new();
        for group in types.chunks(Self::GROUP) {
            let mut sql = String::from("SELECT ");
            for (i, (name, _)) in group.iter().enumerate() {
                if i != 0 {
                    sql.push(',');
                }
                let name = match name {
                    Destination::Expression(sql) => sql,
                    Destination::Embedding(member) => &embeddings
                        .get(*member)
                        .ok_or(Failure::Encoding(
                            "pgvector literal requires the corresponding installed extension type",
                        ))?
                        .1,
                };
                write!(sql, "CAST(${} AS {name}\n)", i.wrapping_add(1)).expect("String formatting");
            }
            let types = inspect(wire, &sql, Boundary::Checkpoint, group.len()).await?;
            for ((dest, _), id) in group.iter().zip(&types) {
                if let Destination::Embedding(member) = dest
                    && embeddings
                        .get(*member)
                        .is_none_or(|(oid, _)| *oid != id.declared)
                {
                    return Err(Failure::Shape(
                        "pgvector literal destination changed before execution",
                    ));
                }
            }
            probes.push(Probe { sql, types });
        }
        // Built-in storage can render without catalog SQL. A custom storage type may
        // have nested attributes; resolve the declared identity as well as its base.
        let mut selected = Vec::new();
        for ((_, adapted), ty) in types.iter().zip(probes.iter().flat_map(|p| &p.types)) {
            let custom = crate::rows::Codec::from_oid(ty.base).is_none();
            if *adapted || custom {
                selected.push(ty.declared);
            }
            if custom && ty.base != ty.declared {
                selected.push(ty.base);
            }
        }
        selected.sort_unstable();
        selected.dedup();
        let mut destinations = HashMap::new();
        let mut arrays = HashMap::new();
        for entry in catalog.describe(wire, &selected, affine).await? {
            if let Some(array) = entry.element.as_ref() {
                arrays.insert(entry.oid, array.clone());
            }
            destinations.insert(entry.oid, entry.text_destination()?);
        }
        Ok(Self {
            probes: probes.into(),
            arrays,
            types,
            embeddings,
            destinations,
        })
    }
    pub(super) fn get(&self, index: usize) -> Option<&Identity> {
        self.probes
            .get(index / Self::GROUP)?
            .types
            .get(index % Self::GROUP)
    }
    pub(super) fn checks(&self, array_nulls: bool) -> LiteralChecks {
        LiteralChecks {
            probes: Arc::clone(&self.probes),
            array_nulls,
        }
    }
}
/// Only facts needed to run the rendered SQL survive admission; literal values are no longer retained.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct LiteralChecks {
    probes: Arc<[Probe]>,
    array_nulls: bool,
}
impl LiteralChecks {
    /// Flush, not Sync: the selected backend remains attached until the target exchange.
    pub(crate) async fn confirm(&self, wire: &mut Wire) -> Result<(), Failure> {
        if self.array_nulls {
            crate::array::require_array_nulls(wire, false).await?;
        }
        for p in self.probes.iter() {
            if inspect(wire, &p.sql, Boundary::Dependent, p.types.len()).await? != p.types {
                query::end_description(wire).await?;
                return Err(Failure::Shape(
                    "literal destination changed before execution",
                ));
            }
        }
        Ok(())
    }
}
