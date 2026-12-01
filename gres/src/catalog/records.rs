//! Live attributes of reached composite types; share the owning type's retention and invalidation.
use std::collections::HashMap;
use std::fmt::Write as _;

use super::Catalog;
use crate::failure::Failure;
use crate::query;
use crate::wire::Wire;

pub(crate) type RecordLayouts = HashMap<u32, Vec<(String, u32, i32)>>;
impl Catalog {
    pub(crate) async fn records(
        &mut self,
        wire: &mut Wire,
        roots: &[u32],
        affine: bool,
    ) -> Result<RecordLayouts, Failure> {
        let state = self.synchronize(wire);
        let in_transaction = wire.in_transaction();
        let mut result = HashMap::with_capacity(roots.len());
        let mut missing = Vec::new();
        for &oid in roots {
            if let Some(fields) = self.cached(oid).and_then(|e| e.attributes.as_ref()) {
                result.insert(oid, fields.clone());
            } else {
                missing.push(oid);
            }
        }
        super::report_lookups(wire, roots.len(), missing.len());
        if missing.is_empty() {
            return Ok(result);
        }
        let mut sql = String::from(
            "SELECT t.oid,a.attname,a.atttypid,a.atttypmod FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=t.typrelid AND a.attnum>0 AND NOT a.attisdropped WHERE t.typtype='c' AND t.oid IN (",
        );
        for (i, oid) in missing.iter().enumerate() {
            if i != 0 {
                sql.push(',');
            }
            write!(sql, "{oid}").expect("String formatting");
        }
        sql.push_str(") ORDER BY t.oid,a.attnum");
        for row in query::catalog(wire, &sql, &[], affine || in_transaction).await? {
            let [Some(parent), name, child, modifier]: [Option<String>; 4] = row
                .try_into()
                .map_err(|_| Failure::Protocol("wrong record catalog row width"))?
            else {
                return Err(Failure::Protocol("missing composite type identity"));
            };
            let oid = parent
                .parse()
                .map_err(|_| Failure::Protocol("invalid composite type OID"))?;
            let fields = result.entry(oid).or_default();
            match (name, child, modifier) {
                (Some(name), Some(child), Some(modifier)) => fields.push((
                    name,
                    child
                        .parse()
                        .map_err(|_| Failure::Protocol("invalid attribute OID"))?,
                    modifier
                        .parse()
                        .map_err(|_| Failure::Protocol("invalid attribute type modifier"))?,
                )),
                (None, None, None) => {}, // Existing record with no live attributes.
                _ => return Err(Failure::Protocol("incomplete record attribute")),
            }
        }
        // Attributes join their type's entry, so they share its transaction and lifetime.
        let publish = wire.type_state().generation == state.generation;
        for oid in missing {
            let fields = result.get(&oid).ok_or(Failure::MissingType)?;
            if publish && let Some(cached) = self.cached_mut(oid) {
                cached.attributes = Some(fields.clone());
            }
        }
        Ok(result)
    }
}
