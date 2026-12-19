//! Isolate capture and first subsequent write; moving eager copies to the writer
//! would pass a capture-only measurement. Run explicitly on a profiling build.

use std::time::Instant;

use jai_semantic_model::{AggregateKey, AggregateKind, SemanticStoreOwner};

#[test]
#[ignore = "reports snapshot and post-snapshot write costs, not a latency gate"]
fn capture_and_write() {
    fn key(index: usize) -> AggregateKey {
        AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: format!("Record_{index}"),
            source_fingerprint: index as u64,
        }
    }
    for population in [128, 4096, 32768] {
        let owner = SemanticStoreOwner::new();
        {
            let mut store = owner.aggregates_mut();
            for i in 0..population {
                store.declare(key(i));
            }
        }
        let mut captures = Vec::new();
        let mut writes = Vec::new();
        for i in population..population + 31 {
            let next_key = key(i);
            let start = Instant::now();
            let image = std::hint::black_box(owner.snapshot());
            captures.push(start.elapsed().as_nanos());
            let start = Instant::now();
            let next = owner.aggregates_mut().declare(next_key.clone());
            writes.push(start.elapsed().as_nanos());
            assert_eq!(image.aggregates().len(), i);
            assert!(image.aggregates().find_key(&next_key).is_none());
            assert_eq!(owner.aggregates().find_key(&next_key), Some(next));
            assert!(image.aggregates().find_key(&key(i - 1)).is_some());
        }
        captures.sort_unstable();
        writes.sort_unstable();
        println!(
            "records={population} capture_ns={} first_write_ns={} samples={}",
            captures[15],
            writes[15],
            captures.len()
        );
    }
}

#[test]
#[ignore = "reports interner snapshot and first-write costs"]
fn capture_interner_indexes_and_write() {
    use jai_semantic_model::{ConstantValue, PrimitiveType, Type};
    for population in [128u64, 4096, 32768] {
        let owner = SemanticStoreOwner::new();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let ty = |length| Type::FixedArray { element, length };
        let value = |i: u64| ConstantValue::Integer(i.into());
        for i in 0..population {
            owner.intern_type(ty(i));
            owner.intern_constant(value(i));
        }
        let mut captures = Vec::new();
        let mut writes = Vec::new();
        for i in population..population + 31 {
            let start = Instant::now();
            let image = std::hint::black_box(owner.snapshot());
            captures.push(start.elapsed().as_nanos());
            let start = Instant::now();
            let t = owner.intern_type(ty(i));
            let c = owner.intern_constant(value(i));
            writes.push(start.elapsed().as_nanos());
            assert!(image.types().find(&ty(i)).is_none());
            assert!(image.constants().find(&value(i)).is_none());
            assert!(image.types().get(t).is_none());
            assert!(image.constants().get(c).is_none());
            assert_eq!(owner.types().find(&ty(i)), Some(t));
            assert_eq!(owner.constants().find(&value(i)), Some(c));
        }
        captures.sort_unstable();
        writes.sort_unstable();
        println!(
            "pairs={population} capture_ns={} first_pair_write_ns={} samples=31",
            captures[15], writes[15]
        );
    }
}
