//! Process-wide interned strings.
//!
//! A [`Symbol`] names one immutable string that lives until the process
//! exits. Interning the same text from any thread yields the same symbol, so
//! a symbol is a `Copy` pointer and equality compares pointers. The text is
//! leaked on purpose: identifiers are few, shared by every unit, compile-time
//! job and worker, and never worth the bookkeeping of reclaiming them.
//!
//! Hashing writes a content hash computed once at interning, so a map keyed
//! by symbols iterates in the same order in every run. Ordering compares the
//! text, so a `BTreeMap` keyed by symbols iterates exactly as one keyed by
//! the strings did. A symbol is not `Borrow<str>`: its hash is not the hash
//! of its text, so keyed lookups by text go through [`Symbol::lookup`].

use std::cmp::Ordering;
use std::fmt;
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Deref;
use std::sync::{Mutex, MutexGuard};

#[derive(Clone, Copy)]
pub struct Symbol(&'static Entry);

#[derive(Default)]
struct Entry {
    hash: u64,
    text: &'static str,
}

impl Symbol {
    /// The symbol for `text`, interning it on first use.
    pub fn intern(text: &str) -> Self {
        let hash = rustc_hash::FxBuildHasher.hash_one(text);
        let mut shard = shard(hash);
        if let Some(entry) = shard.table.find(hash, |entry| entry.text == text) {
            return Self(entry);
        }
        let entry = shard.allocate(hash, text);
        shard.table.insert_unique(hash, entry, |entry| entry.hash);
        Self(entry)
    }

    /// The symbol for `text` if anything interned it. Text nobody interned
    /// names nothing, so a lookup keyed by it can stop without one.
    pub fn lookup(text: &str) -> Option<Self> {
        let hash = rustc_hash::FxBuildHasher.hash_one(text);
        shard(hash)
            .table
            .find(hash, |entry| entry.text == text)
            .map(|entry| Self(entry))
    }

    pub fn as_str(self) -> &'static str {
        self.0.text
    }

    /// The texts of `symbols` joined by `separator`, as `[&str]::join`
    /// would join them: a dotted path such as `Module.Name`.
    pub fn join(symbols: &[Symbol], separator: &str) -> String {
        let mut joined = String::new();
        for (index, symbol) in symbols.iter().enumerate() {
            if index > 0 {
                joined.push_str(separator);
            }
            joined.push_str(symbol);
        }
        joined
    }
}

const SHARD_COUNT: usize = 16;
const TEXT_CHUNK: usize = 64 * 1024;
const ENTRY_CHUNK: usize = 1024;

static SHARDS: [Mutex<Shard>; SHARD_COUNT] = [const { Mutex::new(Shard::new()) }; SHARD_COUNT];

fn shard(hash: u64) -> MutexGuard<'static, Shard> {
    // The table indexes buckets by the low bits and tags them with the top
    // seven, so the shard takes bits between the two.
    SHARDS[(hash >> 48) as usize % SHARD_COUNT]
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One lock's share of the table, with the leaked chunks its new entries
/// are carved from.
struct Shard {
    table: hashbrown::HashTable<&'static Entry>,
    text: &'static mut [u8],
    entries: &'static mut [Entry],
}

impl Shard {
    const fn new() -> Self {
        Self {
            table: hashbrown::HashTable::new(),
            text: &mut [],
            entries: &mut [],
        }
    }

    fn allocate(&mut self, hash: u64, text: &str) -> &'static Entry {
        let text = self.copy_text(text);
        if self.entries.is_empty() {
            self.entries = Vec::from_iter((0..ENTRY_CHUNK).map(|_| Entry::default())).leak();
        }
        let (entry, rest) = std::mem::take(&mut self.entries)
            .split_first_mut()
            .expect("a refilled entry chunk is not empty");
        self.entries = rest;
        *entry = Entry { hash, text };
        entry
    }

    fn copy_text(&mut self, text: &str) -> &'static str {
        if text.len() > self.text.len() {
            // A long string gets storage of its own rather than stranding
            // the free tail of the current chunk.
            if text.len() >= TEXT_CHUNK / 4 {
                return String::from(text).leak();
            }
            self.text = vec![0; TEXT_CHUNK].leak();
        }
        let (bytes, rest) = std::mem::take(&mut self.text).split_at_mut(text.len());
        self.text = rest;
        bytes.copy_from_slice(text.as_bytes());
        std::str::from_utf8(bytes).expect("interned bytes were copied from a str")
    }
}

impl PartialEq for Symbol {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}

impl Eq for Symbol {}

impl Hash for Symbol {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.hash);
    }
}

impl Ord for Symbol {
    fn cmp(&self, other: &Self) -> Ordering {
        if self == other {
            Ordering::Equal
        } else {
            self.as_str().cmp(other.as_str())
        }
    }
}

impl PartialOrd for Symbol {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Deref for Symbol {
    type Target = str;

    fn deref(&self) -> &str {
        self.0.text
    }
}

impl AsRef<str> for Symbol {
    fn as_ref(&self) -> &str {
        self.0.text
    }
}

impl fmt::Debug for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.0.text, f)
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.0.text, f)
    }
}

impl Default for Symbol {
    fn default() -> Self {
        Self::intern("")
    }
}

impl From<&str> for Symbol {
    fn from(text: &str) -> Self {
        Self::intern(text)
    }
}

impl From<&String> for Symbol {
    fn from(text: &String) -> Self {
        Self::intern(text)
    }
}

impl From<String> for Symbol {
    fn from(text: String) -> Self {
        Self::intern(&text)
    }
}

impl From<Symbol> for String {
    fn from(symbol: Symbol) -> Self {
        symbol.as_str().to_owned()
    }
}

impl PartialEq<str> for Symbol {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for Symbol {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for Symbol {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<Symbol> for str {
    fn eq(&self, other: &Symbol) -> bool {
        self == other.as_str()
    }
}

impl PartialEq<Symbol> for &str {
    fn eq(&self, other: &Symbol) -> bool {
        *self == other.as_str()
    }
}

impl PartialEq<Symbol> for String {
    fn eq(&self, other: &Symbol) -> bool {
        self == other.as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::Symbol;

    #[test]
    fn equal_text_is_one_symbol_across_threads() {
        let here = Symbol::intern("interned_across_threads");
        let there = std::thread::spawn(|| Symbol::intern("interned_across_threads"))
            .join()
            .expect("interning thread");
        assert_eq!(here, there);
        assert!(std::ptr::eq(here.as_str(), there.as_str()));
        assert_ne!(here, Symbol::intern("interned_across_threads_"));
    }

    #[test]
    fn order_follows_the_text_not_interning_order() {
        let later = Symbol::intern("order_zz");
        let earlier = Symbol::intern("order_aa");
        assert!(earlier < later);
        let mut names = vec![later, earlier, Symbol::intern("order_mm")];
        names.sort();
        assert_eq!(
            names,
            ["order_aa", "order_mm", "order_zz"].map(Symbol::intern)
        );
    }

    #[test]
    fn lookup_finds_only_interned_text() {
        assert_eq!(Symbol::lookup("lookup_never_interned_text"), None);
        let symbol = Symbol::intern("lookup_interned_text");
        assert_eq!(Symbol::lookup("lookup_interned_text"), Some(symbol));
    }

    #[test]
    fn text_survives_chunk_refills() {
        let long = "x".repeat(super::TEXT_CHUNK);
        let symbols = (0..20_000)
            .map(|index| (index, Symbol::intern(&format!("chunk_refill_{index}"))))
            .collect::<Vec<_>>();
        assert_eq!(Symbol::intern(&long).as_str(), long);
        for (index, symbol) in symbols {
            assert_eq!(symbol, *format!("chunk_refill_{index}"));
            assert_eq!(symbol, Symbol::intern(&format!("chunk_refill_{index}")));
        }
    }
}
