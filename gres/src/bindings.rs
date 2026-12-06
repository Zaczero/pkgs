//! Lower one textual SQL fragment to PostgreSQL wire slots. Only referenced objects cross into the value list.
use std::collections::HashMap;
use std::fmt::Write as _;

use pyo3::exceptions::{PyIndexError, PyKeyError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PySequence, PyString,
    PyTuple, PyType,
};

use crate::failure::Failure;
use crate::literal::{self, Hole, Rendered};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Style {
    Named,
    Numbered,
    Captured,
}
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub(crate) enum Key<'a> {
    Name(&'a str),
    Index(usize),
}
/// Sparse mapping from submitted slots to the caller's placeholders. Ordinary ordered
/// positional bindings require no entries; nested SQL retains its own source keys.
#[pyclass(frozen, module = "gres._lib")]
#[derive(Default)]
pub(crate) struct Origins(Vec<(usize, Origin)>);
#[derive(Clone, Debug)]
pub(crate) enum Origin {
    Name(String),
    Index(usize),
}
impl Origins {
    fn record(&mut self, slot: usize, key: Key<'_>) {
        let origin = match key {
            Key::Index(i) if i == slot => return,
            Key::Index(i) => Origin::Index(i),
            Key::Name(name) => Origin::Name(name.to_owned()),
        };
        self.0.push((slot, origin));
    }
    pub(crate) fn key(origins: Option<&Self>, slot: usize) -> Key<'_> {
        match origins
            .and_then(|m| {
                m.0.binary_search_by_key(&slot, |v| v.0)
                    .ok()
                    .and_then(|i| m.0.get(i))
            })
            .map(|v| &v.1)
        {
            Some(Origin::Name(name)) => Key::Name(name),
            Some(Origin::Index(i)) => Key::Index(*i),
            None => Key::Index(slot),
        }
    }
}
impl Origin {
    pub(crate) fn as_key(&self) -> Key<'_> {
        match self {
            Self::Name(n) => Key::Name(n),
            Self::Index(i) => Key::Index(*i),
        }
    }
}
impl Key<'_> {
    pub(crate) fn owned(self) -> Origin {
        match self {
            Self::Name(n) => Origin::Name(n.to_owned()),
            Self::Index(i) => Origin::Index(i),
        }
    }
    /// Attach the placeholder to a parameter error and lead its message with it, as `$2: …`
    /// or `$name: …`; every parameter error is labelled exactly once, here.
    pub(crate) fn label(self, error: &Bound<'_, PyAny>) -> PyResult<()> {
        let placeholder = match self {
            Self::Name(name) => {
                error.setattr("_parameter_name", name)?;
                format!("${name}")
            },
            Self::Index(index) => {
                let position = index.wrapping_add(1);
                error.setattr("_parameter_position", position)?;
                format!("${position}")
            },
        };
        let message = error.getattr("args")?.get_item(0)?.str()?;
        error.setattr("args", (format!("{placeholder}: {message}"),))
    }
}
fn encoding(msg: &'static str) -> PyErr {
    Failure::Encoding(msg).python(false, false)
}
fn binding_error(py: Python<'_>, msg: &'static str) -> PyResult<PyErr> {
    let err = encoding(msg);
    err.value(py).setattr("_phase", "bind")?;
    Ok(err)
}
/// Name the first supplied positional value that no placeholder reads.
fn unreferenced(py: Python<'_>, index: usize) -> PyResult<PyErr> {
    let err = encoding("supplied but the SQL does not reference it");
    let value = err.value(py);
    value.setattr("_phase", "bind")?;
    Key::Index(index).label(value)?;
    Ok(err)
}
impl Key<'_> {
    /// Report the placeholder the caller can fix, not a renumbered protocol slot.
    fn missing(self, py: Python<'_>) -> PyResult<PyErr> {
        let err = encoding("the SQL references it but no value was supplied");
        let value = err.value(py);
        value.setattr("_phase", "bind")?;
        self.label(value)?;
        Ok(err)
    }
}
const fn ident_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || !c.is_ascii()
}
const fn ident_char(c: u8) -> bool {
    ident_start(c) || c.is_ascii_digit()
}
fn prefix(bytes: &[u8], pred: impl Fn(u8) -> bool) -> usize {
    bytes.iter().position(|&c| !pred(c)).unwrap_or(bytes.len())
}

/// Return the remaining input after a quoted token; a newline continuation inherits escape mode.
fn quoted(mut s: &[u8], quote: u8, escapes: bool) -> PyResult<&[u8]> {
    while let Some((&c, rest)) = s.split_first() {
        s = rest;
        if c == b'\\' && escapes {
            s = s.get(1..).unwrap_or_default();
        } else if c == quote {
            if let Some(after) = s.strip_prefix(&[quote]) {
                s = after;
                continue;
            }
            if quote == b'\'' {
                let mut look = s;
                let mut newline = false;
                loop {
                    let (ws, next) = look.split_at(prefix(look, |b| {
                        matches!(b, b' ' | b'\t' | b'\r' | b'\n' | 0x0C | 0x0B)
                    }));
                    newline |= ws.iter().any(|c| matches!(c, b'\r' | b'\n'));
                    look = next;
                    if let Some(comment) = look.strip_prefix(b"--") {
                        look = comment
                            .get(prefix(comment, |c| !matches!(c, b'\r' | b'\n'))..)
                            .unwrap_or_default();
                    } else {
                        break;
                    }
                }
                if newline && let Some(after) = look.strip_prefix(b"'") {
                    s = after;
                    continue;
                }
            }
            return Ok(s);
        }
    }
    Err(encoding("unterminated SQL quote"))
}
fn block_comment(mut s: &[u8]) -> PyResult<&[u8]> {
    let mut depth = 1_usize;
    while let Some((_, rest)) = s.split_first() {
        if let Some(after) = s.strip_prefix(b"/*") {
            depth = depth.wrapping_add(1);
            s = after;
        } else if let Some(after) = s.strip_prefix(b"*/") {
            depth = depth.wrapping_sub(1);
            s = after;
            if depth == 0 {
                return Ok(s);
            }
        } else {
            s = rest;
        }
    }
    Err(encoding("unterminated SQL block comment"))
}
/// Extract a low-cardinality operation and an optional confidently static bare relation.
/// Never walk an unbounded input or copy a token that might be a runtime fragment.
#[pyfunction]
pub(crate) fn sql_summary(sql: &str, static_target: bool) -> (Option<&str>, Option<&str>) {
    fn tokens(mut s: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
        let mut depth = 0_usize;
        std::iter::from_fn(move || {
            loop {
                s = s.trim_ascii_start();
                let (&b, rest) = s.split_first()?;
                if let Some(comment) = s.strip_prefix(b"/*") {
                    s = block_comment(comment).ok()?;
                } else if let Some(comment) = s.strip_prefix(b"--") {
                    s = comment
                        .split_at(prefix(comment, |b| !matches!(b, b'\r' | b'\n')))
                        .1;
                } else if matches!(b, b'\'' | b'"') {
                    // Either standard-conforming-strings mode can reach this shape. An
                    // ambiguous escape is not grounds for finding a target beyond it.
                    let end = quoted(rest, b, b == b'\'').ok()?;
                    let (token, _) = s.split_at(s.len().wrapping_sub(end.len()));
                    s = end;
                    return Some((depth, token));
                } else if b == b'$'
                    && (rest.first() == Some(&b'$')
                        || rest.get(prefix(rest, ident_char)) == Some(&b'$'))
                {
                    // A dollar-quoted body may contain SQL-looking text; stop rather than inspect it.
                    s = &[];
                    return None;
                } else {
                    let n = if ident_start(b) {
                        prefix(rest, |c| ident_char(c) || c == b'$')
                    } else {
                        0
                    };
                    let (token, end) = s.split_at(n.wrapping_add(1));
                    s = end;
                    match b {
                        b'(' => {
                            let before = depth;
                            depth = depth.saturating_add(1);
                            return Some((before, token));
                        },
                        b')' => depth = depth.saturating_sub(1),
                        _ => return Some((depth, token)),
                    }
                }
            }
        })
    }
    let bounded = sql.floor_char_boundary(4096);
    let source = sql.split_at(bounded).0;
    let mut scan =
        tokens(source.as_bytes()).filter_map(|(depth, word)| (depth == 0).then_some(word));
    let Some(mut word) = scan.next() else {
        return (None, None);
    };
    let mut target_ok = static_target;
    if word.eq_ignore_ascii_case(b"WITH") {
        // A CTE is not a collection; don't confuse its alias with a static relation.
        target_ok = false;
        let Some(main) = scan.by_ref().take_while(|&w| w != b";").find(|w| {
            [
                b"SELECT".as_slice(),
                b"INSERT",
                b"UPDATE",
                b"DELETE",
                b"MERGE",
            ]
            .iter()
            .any(|op| w.eq_ignore_ascii_case(op))
        }) else {
            return (None, None);
        };
        word = main;
    }
    let verbs = [
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "COPY",
        "VALUES",
        "TABLE",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "COMMENT",
        "GRANT",
        "REVOKE",
        "ANALYZE",
        "VACUUM",
        "EXPLAIN",
        "CALL",
        "DO",
        "LISTEN",
        "NOTIFY",
        "UNLISTEN",
        "SET",
        "SHOW",
        "RESET",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT",
        "RELEASE",
        "DECLARE",
        "FETCH",
        "MOVE",
        "CLOSE",
        "LOCK",
        "DISCARD",
        "PREPARE",
        "EXECUTE",
        "DEALLOCATE",
        "REFRESH",
        "REINDEX",
        "CHECKPOINT",
    ];
    let Some(verb) = verbs
        .into_iter()
        .find(|op| word.eq_ignore_ascii_case(op.as_bytes()))
    else {
        return (None, None);
    };
    let op = str::from_utf8(word).expect("ASCII operation");
    if !target_ok {
        return (Some(op), None);
    }
    let next = match verb {
        "SELECT" | "DELETE" => scan
            .by_ref()
            .take_while(|&w| w != b";")
            .find(|w| w.eq_ignore_ascii_case(b"FROM"))
            .and_then(|_| scan.next()),
        "INSERT" | "MERGE" => scan
            .next()
            .filter(|w| w.eq_ignore_ascii_case(b"INTO"))
            .and_then(|_| scan.next()),
        "UPDATE" | "COPY" | "TABLE" | "CALL" => scan.next(),
        _ => None,
    };
    let Some(target) = next.filter(|w| {
        w.len() <= 63
            && w.first().is_some_and(u8::is_ascii_alphabetic)
            && w.iter().all(|&b| b.is_ascii_alphanumeric() || b == b'_')
            && ![
                b"ONLY".as_slice(),
                b"SELECT",
                b"LATERAL",
                b"VALUES",
                b"STDIN",
                b"STDOUT",
            ]
            .iter()
            .any(|kw| w.eq_ignore_ascii_case(kw))
    }) else {
        return (Some(op), None);
    };
    let following = scan.next();
    if matches!(following, Some(b"." | b"(")) && matches!(verb, "SELECT" | "DELETE" | "TABLE") {
        // A function or schema-qualified name is outside this conservative shorthand.
        return (Some(op), None);
    }
    if following == Some(b".".as_slice()) {
        return (Some(op), None);
    }
    (Some(op), str::from_utf8(target).ok())
}

/// Scan from the last binding boundary. A match borrows both its logical name and source span.
struct Reference<'a> {
    before: &'a str,
    after: &'a str,
    style: Style,
    key: Key<'a>,
}
fn reference(sql: &str, standard: bool, interpolation: usize) -> PyResult<Option<Reference<'_>>> {
    let mut s = sql.as_bytes();
    while let Some((&c, rest)) = s.split_first() {
        if c == b'-'
            && let Some(comment) = s.strip_prefix(b"--")
        {
            s = comment
                .split_at(prefix(comment, |b| !matches!(b, b'\r' | b'\n')))
                .1;
            continue;
        }
        if let Some(comment) = s.strip_prefix(b"/*") {
            s = block_comment(comment)?;
            continue;
        }
        if matches!(c, b'e' | b'E')
            && let Some(body) = rest.strip_prefix(b"'")
        {
            s = quoted(body, b'\'', true)?;
            continue;
        }
        if matches!(c, b'\'' | b'"') {
            s = quoted(rest, c, c == b'\'' && !standard)?;
            continue;
        }
        if ident_start(c) {
            s = rest
                .split_at(prefix(rest, |b| ident_char(b) || b == b'$'))
                .1;
            continue;
        }
        if c == 0 {
            let before = sql.split_at(sql.len().wrapping_sub(s.len())).0;
            let after = sql.split_at(sql.len().wrapping_sub(rest.len())).1;
            if before
                .as_bytes()
                .last()
                .into_iter()
                .chain(rest.first())
                .any(|&b| ident_char(b) || matches!(b, b'$' | b'\'' | b'"' | 0))
            {
                return Err(encoding(
                    "interpolation must stand for a complete SQL token",
                ));
            }
            return Ok(Some(Reference {
                before,
                after,
                style: Style::Captured,
                key: Key::Index(interpolation),
            }));
        }
        if c != b'$' {
            s = rest;
            continue;
        }
        let tag_len = if rest.first().is_some_and(|&b| ident_start(b)) {
            prefix(rest, ident_char)
        } else {
            0
        };
        let (tag, tail) = rest.split_at(tag_len);
        if let Some(body) = tail.strip_prefix(b"$") {
            let delimiter = sql
                .get(sql.len().wrapping_sub(s.len())..sql.len().wrapping_sub(body.len()))
                .expect("UTF-8 dollar delimiter");
            let body = sql.split_at(sql.len().wrapping_sub(body.len())).1;
            s = body
                .split_once(delimiter)
                .ok_or_else(|| encoding("unterminated SQL dollar quote"))?
                .1
                .as_bytes();
            continue;
        }
        let (kind, key, next) = if !tag.is_empty() {
            (
                Style::Named,
                Key::Name(str::from_utf8(tag).expect("complete UTF-8 binding name")),
                tail,
            )
        } else if rest.first().is_some_and(u8::is_ascii_digit) {
            let (digits, next) = rest.split_at(prefix(rest, |b| b.is_ascii_digit()));
            if next.first().is_some_and(|&b| ident_start(b) || b == b'$') {
                return Err(encoding("unexpected identifier after numbered parameter"));
            }
            let index = str::from_utf8(digits)
                .expect("ASCII digits")
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .ok_or_else(|| encoding("invalid numbered parameter position"))?;
            (Style::Numbered, Key::Index(index), next)
        } else {
            // PostgreSQL has no bare `$` parameter; one obvious spelling per placeholder.
            return Err(encoding(
                "a bare $ is not a SQL parameter; write $1, $2, ... or $name",
            ));
        };
        let before = sql.split_at(sql.len().wrapping_sub(s.len())).0;
        let after = sql.split_at(sql.len().wrapping_sub(next.len())).1;
        return Ok(Some(Reference {
            before,
            after,
            style: kind,
            key,
        }));
    }
    Ok(None)
}

/// Each visit has its own cursor and interpolation counter; named and numbered aliases belong to the owner.
struct Frame<'py> {
    text: PyBackedStr,
    cursor: usize,
    params: Option<Bound<'py, PyAny>>,
    owner: usize,
    style: Option<Style>,
    interpolation: usize,
    captured: bool,
    type_only: bool,
    literal: Option<(usize, usize, literal::Input)>,
}
impl<'py> Frame<'py> {
    fn new(
        text: PyBackedStr,
        params: Option<Bound<'py, PyAny>>,
        owner: usize,
        captured: bool,
    ) -> PyResult<Self> {
        if !captured && text.as_bytes().contains(&0) {
            return Err(encoding("SQL contains NUL"));
        }
        Ok(Self {
            text,
            cursor: 0,
            params,
            owner,
            style: None,
            interpolation: 0,
            captured,
            type_only: false,
            literal: None,
        })
    }
}
/// Positions of a root positional sequence that the SQL references. Short sequences, the
/// common case, use a bitmask without allocating.
enum Referenced {
    Mask { len: usize, seen: u64 },
    Many(Vec<bool>),
}
impl Referenced {
    fn new(len: usize) -> Self {
        if len <= 64 {
            Self::Mask { len, seen: 0 }
        } else {
            Self::Many(vec![false; len])
        }
    }
    fn mark(&mut self, index: usize) {
        match self {
            Self::Mask { len, seen } if index < *len => *seen |= 1 << index,
            Self::Mask { .. } => {},
            Self::Many(seen) => {
                if let Some(slot) = seen.get_mut(index) {
                    *slot = true;
                }
            },
        }
    }
    fn first_unreferenced(&self) -> Option<usize> {
        match self {
            Self::Mask { len, seen } => (0..*len).find(|i| seen & (1 << i) == 0),
            Self::Many(seen) => seen.iter().position(|s| !s),
        }
    }
}
#[derive(Default)]
struct Slots {
    // The normal $1, $2, ... prefix already names its wire slots. Only reordered
    // or fragment-shifted positions need entries in the sparse map.
    ordered: usize,
    names: HashMap<String, usize>,
    positions: HashMap<usize, usize>,
}
impl Slots {
    fn get(&self, key: Key<'_>) -> Option<usize> {
        match key {
            Key::Name(name) => self.names.get(name),
            Key::Index(i) if i < self.ordered => return Some(i.wrapping_add(1)),
            Key::Index(i) => self.positions.get(&i),
        }
        .copied()
    }
    fn remember(&mut self, key: Key<'_>, slot: usize) {
        match key {
            Key::Name(name) => {
                self.names.insert(name.to_owned(), slot);
            },
            Key::Index(i) if i == self.ordered && i.wrapping_add(1) == slot => self.ordered = slot,
            Key::Index(i) => {
                self.positions.insert(i, slot);
            },
        }
    }
}
/// A repeatable statement has one row of fixed child values and root slots selected by
/// the same lexer as an ordinary query. No SQL text or child binding is revisited per set.
#[pyclass(frozen, module = "gres._lib")]
#[derive(Default)]
pub(crate) struct BatchSlots {
    live: Vec<(usize, SlotKey, bool)>,
    named: bool,
    fixed: Vec<Py<PyAny>>,
    captured: bool,
}
enum SlotKey {
    Name(Py<PyString>),
    Index(usize),
}
impl SlotKey {
    fn missing(&self, py: Python<'_>) -> PyResult<PyErr> {
        match self {
            Self::Name(name) => Key::Name(name.bind(py).to_str()?),
            Self::Index(i) => Key::Index(*i),
        }
        .missing(py)
    }
}

/// Built-in containers need no Python dispatch; subclasses retain their own indexing.
#[derive(Clone, Copy)]
enum Bundle<'a, 'py> {
    Tuple(&'a Bound<'py, PyTuple>),
    List(&'a Bound<'py, PyList>),
    Dict(&'a Bound<'py, PyDict>),
    Other(&'a Bound<'py, PyAny>),
}
impl<'a, 'py> Bundle<'a, 'py> {
    fn new(value: &'a Bound<'py, PyAny>) -> Self {
        if let Ok(tuple) = value.cast_exact::<PyTuple>() {
            return Self::Tuple(tuple);
        }
        if let Ok(list) = value.cast_exact::<PyList>() {
            return Self::List(list);
        }
        value
            .cast_exact::<PyDict>()
            .map_or(Self::Other(value), Self::Dict)
    }
    fn by_index(self, index: usize) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self {
            Self::Tuple(tuple) => Ok(if index < tuple.len() {
                Some(tuple.get_borrowed_item(index)?.to_owned())
            } else {
                None
            }),
            Self::List(list) => optional(list.get_item(index), list.py()),
            Self::Dict(dict) => optional(dict.get_item(index), dict.py()).map(Option::flatten),
            Self::Other(obj) => optional(obj.get_item(index), obj.py()),
        }
    }
    fn by_name<K: IntoPyObject<'py>>(self, key: K) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self {
            Self::Dict(dict) => optional(dict.get_item(key), dict.py()).map(Option::flatten),
            Self::Other(obj) => optional(obj.get_item(key), obj.py()),
            Self::Tuple(_) | Self::List(_) => unreachable!("positional parameter container"),
        }
    }
}
#[pymethods]
impl BatchSlots {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(
        &self,
        visit: pyo3::class::gc::PyVisit<'_>,
    ) -> Result<(), pyo3::class::gc::PyTraverseError> {
        for (_, key, _) in &self.live {
            if let SlotKey::Name(name) = key {
                visit.call(name)?;
            }
        }
        for value in &self.fixed {
            visit.call(value)?;
        }
        Ok(())
    }
    #[getter]
    const fn parameterized(&self) -> bool {
        !self.fixed.is_empty()
    }
    pub(crate) fn bind(&self, bundle: &Bound<'_, PyAny>) -> PyResult<Vec<Py<PyAny>>> {
        let py = bundle.py();
        let named = is_mapping(bundle);
        if bundle.is_instance_of::<PyString>()
            || bundle.is_instance_of::<PyBytes>()
            || bundle.is_instance_of::<PyByteArray>()
            || crate::value_protocol::is_sequence_value(bundle)
            || !(named || bundle.is_instance_of::<PySequence>())
        {
            return Err(binding_error(
                py,
                "params must be a mapping or a non-text sequence of values",
            )?);
        }
        if self.captured && !bundle.is_empty()? {
            return Err(binding_error(
                py,
                "params must be empty: captured SQL has no externally rebindable parameters",
            )?);
        }
        let mut values: Vec<_> = self.fixed.iter().map(|v| v.clone_ref(py)).collect();
        if !self.live.is_empty() && self.named != named {
            return Err(binding_error(
                py,
                if self.named {
                    "params must be a mapping for named placeholders"
                } else {
                    "params must be a non-text sequence for numbered placeholders"
                },
            )?);
        }
        if !self.captured && !self.named {
            let supplied = bundle.len()?;
            if supplied > self.live.len() {
                let index = (0..supplied)
                    .find(|i| {
                        !self
                            .live
                            .iter()
                            .any(|(_, key, _)| matches!(key, SlotKey::Index(read) if i == read))
                    })
                    .unwrap_or(self.live.len());
                return Err(unreferenced(py, index)?);
            }
        }
        let bundle = Bundle::new(bundle);
        for (index, key, default) in &self.live {
            match match key {
                SlotKey::Name(name) => bundle.by_name(name.bind(py)),
                SlotKey::Index(i) => bundle.by_index(*i),
            }? {
                Some(value) => {
                    *values
                        .get_mut(*index)
                        .expect("slot selected during binding") = value.unbind();
                },
                None => {
                    if !*default {
                        return Err(key.missing(py)?);
                    }
                },
            }
        }
        Ok(values)
    }
}
impl BatchSlots {
    /// Width of a tuple prefix that already matches the server slots, without fixed
    /// or reordered positions. A tuple of any other length takes the checked path.
    pub(crate) fn positional_width(&self) -> Option<usize> {
        (!self.captured
            && !self.named
            && self.live.len() == self.fixed.len()
            && self.live.iter().enumerate().all(|(i, (slot, key, _))| {
                *slot == i && matches!(key, SlotKey::Index(k) if *k == i)
            }))
        .then_some(self.fixed.len())
    }
    /// With no overrides a prepared call uses the values owned by the original SQL.
    pub(crate) fn defaults(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        if let Some((_, key, _)) = self.live.iter().find(|(_, _, supplied)| !supplied) {
            return Err(key.missing(py)?);
        }
        Ok(self.fixed.iter().map(|v| v.clone_ref(py)).collect())
    }
}
fn optional<T>(result: PyResult<T>, py: Python<'_>) -> PyResult<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(err)
            if err.is_instance_of::<PyKeyError>(py) || err.is_instance_of::<PyIndexError>(py) =>
        {
            Ok(None)
        },
        Err(err) => Err(err),
    }
}
/// Whether a parameter container binds by name. A tuple or list never does; answering
/// that from its type flags skips the Python-level `collections.abc.Mapping` check that
/// PyO3 runs for anything other than a `dict`.
fn is_mapping(bundle: &Bound<'_, PyAny>) -> bool {
    !(bundle.is_instance_of::<PyTuple>() || bundle.is_instance_of::<PyList>())
        && bundle.is_instance_of::<PyMapping>()
}
/// Render one graph iteratively. Never hash or compare bound Python values. A fragment has its own
/// lexical scope; whitespace around inserted SQL prevents partial tokens or trailing comments from
/// absorbing SQL in its parent. Ordinary strings never take the fragment path.
pub(crate) fn bind_text<'py>(
    sql: PyBackedStr,
    params: Option<&Bound<'py, PyAny>>,
    standard: bool,
    query: &Bound<'py, PyType>,
    identifier: &Bound<'py, PyType>,
    literal_atom: &Bound<'py, PyType>,
    template: Option<&Bound<'py, PyType>>,
    captured: bool,
    adapt_literals: bool,
    mut batch: Option<&mut BatchSlots>,
) -> PyResult<(Rendered, Vec<Py<PyAny>>, Option<Origins>)> {
    // Built-in sequences are already admitted. Keep their borrowed container for
    // the root fragment instead of rechecking ABCs and rediscovering it per slot.
    let root_sequence = params.and_then(|p| {
        p.cast_exact::<PyTuple>()
            .map(Bundle::Tuple)
            .or_else(|_| p.cast_exact::<PyList>().map(Bundle::List))
            .ok()
    });
    let named = root_sequence.is_none() && params.is_some_and(is_mapping);
    if let Some(p) = params
        && root_sequence.is_none()
        && (p.is_instance_of::<PyString>()
            || p.is_instance_of::<PyBytes>()
            || p.is_instance_of::<PyByteArray>()
            || p.is_instance_of::<pyo3::types::PyMemoryView>()
            || crate::value_protocol::is_sequence_value(p)
            || !(named || p.is_instance_of::<PySequence>()))
    {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "query parameters must be a mapping or a sequence of values; write (value,) for a single parameter",
        ));
    }
    // Every element of a positional sequence must be referenced: an unused trailing value
    // is almost always a misplaced argument, not an intentional extra.
    let mut positional = match params {
        Some(p) if batch.is_none() && !captured && !named => Some(Referenced::new(p.len()?)),
        _ => None,
    };
    let mut frame = Frame::new(sql, params.cloned(), 0, captured)?;
    let mut parents = Vec::new();
    let mut rendered = String::with_capacity(frame.text.len());
    let mut holes = Vec::new();
    let mut values = Vec::new();
    let mut owners = HashMap::<usize, (Bound<'py, PyAny>, Slots, Bound<'py, PyAny>)>::new();
    let mut origins = Origins::default();
    let mut root_slots = Slots::default();
    let mut active = std::collections::HashSet::new();
    loop {
        let source = frame
            .text
            .get(frame.cursor..)
            .expect("cursor at token boundary");
        let Some(token) = reference(source, standard, frame.interpolation)? else {
            if frame.captured && source.as_bytes().contains(&0) {
                return Err(encoding("interpolation inside SQL quotes or comments"));
            }
            rendered.push_str(source);
            if let Some((at, start, value)) = frame.literal.take() {
                holes.push(Hole {
                    at,
                    destination: literal::Destination::Expression(
                        rendered.get(start..).expect("type start").to_owned(),
                    ),
                    value,
                });
            }
            let Some(parent) = parents.pop() else { break };
            active.remove(&frame.owner);
            frame = parent;
            rendered.push('\n');
            continue;
        };
        frame.cursor = frame.text.len().wrapping_sub(token.after.len());
        if frame.captured
            && (token.style != Style::Captured || token.before.as_bytes().contains(&0))
        {
            return Err(encoding(
                "template interpolation must appear in SQL code, without text placeholders",
            ));
        }
        rendered.push_str(token.before);
        if frame.owner == 0
            && let (Some(seen), Key::Index(i)) = (positional.as_mut(), token.key)
        {
            seen.mark(i);
        }
        if frame.style.is_some_and(|style| style != token.style) {
            return Err(encoding("use one parameter style per SQL fragment"));
        }
        let live = batch.is_some() && frame.owner == 0 && !frame.captured;
        let bundle = frame.params.as_ref();
        if !live && bundle.is_none() {
            return Err(token.key.missing(query.py())?);
        }
        let sequence = (frame.owner == 0).then_some(root_sequence).flatten();
        if frame.style.is_none()
            && let Some(b) = bundle
            && (token.style == Style::Named) != (sequence.is_none() && is_mapping(b))
            && !(live && b.is_empty()?)
        {
            return Err(binding_error(
                query.py(),
                if token.style == Style::Named {
                    "params must be a mapping for named placeholders"
                } else {
                    "params must be a non-text sequence for numbered placeholders"
                },
            )?);
        }
        frame.style = Some(token.style);
        let slots = if frame.owner == 0 {
            &mut root_slots
        } else {
            &mut owners.get_mut(&frame.owner).expect("live fragment owner").1
        };
        if token.style == Style::Captured {
            frame.interpolation = frame.interpolation.wrapping_add(1);
        }
        if let Some(slot) = slots.get(token.key) {
            if frame.type_only {
                return Err(
                    Failure::Shape("SQL type expression cannot bind a value").python(false, false)
                );
            }
            write!(rendered, "${slot}").expect("String formatting");
            continue;
        }
        let py = query.py();
        let value = if let (Some(sequence), Key::Index(i)) = (sequence, token.key) {
            sequence.by_index(i)?
        } else if let Some(b) =
            bundle.filter(|b| !live || (token.style == Style::Named) == is_mapping(b))
        {
            let bundle = Bundle::new(b);
            match token.key {
                Key::Name(name) => bundle.by_name(name)?,
                Key::Index(i) => bundle.by_index(i)?,
            }
        } else {
            None
        };
        if !live && value.is_none() {
            return Err(token.key.missing(py)?);
        }
        let default = value.is_some();
        let value = value.unwrap_or_else(|| py.None().into_bound(py));
        let mut pending = None;
        let value = if value.is_exact_instance(literal_atom) {
            let label =
                |err| crate::failure::label_input(err, py, |_| Ok("Literal.value".to_owned()));
            let payload = value.getattr(intern!(py, "value"))?;
            let target = value.getattr(intern!(py, "destination"))?;
            if target.is_none() {
                if let Some(name) = crate::pgvector::carrier_type(&payload) {
                    if frame.type_only {
                        return Err(Failure::Shape(
                            "a type modifier cannot require deferred literal encoding",
                        )
                        .python(false, false));
                    }
                    rendered.push_str(" (");
                    holes.push(Hole {
                        at: rendered.len(),
                        destination: literal::Destination::Embedding(name),
                        value: literal::Input::Native(payload.unbind()),
                    });
                    rendered.push_str(") ");
                    continue;
                }
                literal::write(&mut rendered, &payload, false).map_err(label)?;
                continue;
            }
            rendered.push_str(" (");
            let at = rendered.len();
            if literal::simple(&payload)
                && (!adapt_literals || frame.type_only || payload.is_none())
            {
                literal::write(&mut rendered, &payload, true).map_err(label)?;
            } else if frame.type_only {
                return Err(Failure::Shape(
                    "a type modifier cannot require deferred literal encoding",
                )
                .python(false, false));
            } else {
                pending = Some((at, literal::Input::admit(payload).map_err(label)?));
            }
            rendered.push_str(")::");
            target
        } else {
            value
        };
        // Exact built-in data cannot be a fragment or dispatch a user __class__
        // hook. Subclasses and other objects keep the checked structural path.
        let plain = value.is_none()
            || value.is_exact_instance_of::<PyInt>()
            || value.is_exact_instance_of::<PyBool>()
            || value.is_exact_instance_of::<PyFloat>()
            || value.is_exact_instance_of::<PyString>()
            || value.is_exact_instance_of::<PyBytes>();
        let is_template = template.is_some_and(|ty| value.is_exact_instance(ty));
        if !plain && (value.is_instance(query)? || is_template) {
            let owner = value.as_ptr().addr();
            if !active.insert(owner) {
                return Err(encoding("cyclic SQL fragment"));
            }
            let entry = owners.entry(owner);
            let record = match entry {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let fragment = if is_template {
                        query.call1((&value,))?
                    } else {
                        value.clone()
                    };
                    e.insert((value, Slots::default(), fragment))
                },
            };
            let mut child = Frame::new(
                record.2.getattr(intern!(py, "_text"))?.extract()?,
                Some(record.2.getattr(intern!(py, "_params"))?),
                owner,
                record.2.getattr(intern!(py, "_captured"))?.extract()?,
            )?;
            child.type_only =
                frame.type_only || record.2.getattr(intern!(py, "_type_only"))?.is_truthy()?;
            rendered.push(' ');
            child.literal = pending.map(|(at, value)| (at, rendered.len(), value));
            parents.push(std::mem::replace(&mut frame, child));
        } else if !plain && value.is_instance(identifier)? {
            let quoted = identifier
                .call_method1(intern!(py, "_sql"), (value,))?
                .extract::<PyBackedStr>()?;
            rendered.push(' ');
            rendered.push_str(&quoted);
            rendered.push(' ');
        } else {
            if frame.type_only {
                return Err(
                    Failure::Shape("SQL type expression cannot bind a value").python(false, false)
                );
            }
            if live && let Some(plan) = batch.as_deref_mut() {
                plan.named = token.style == Style::Named;
                let key = match token.key {
                    Key::Name(n) => SlotKey::Name(n.into_pyobject(py)?.unbind()),
                    Key::Index(i) => SlotKey::Index(i),
                };
                plan.live.push((values.len(), key, default && plan.named));
            }
            origins.record(values.len(), token.key);
            values.push(value.unbind());
            let slot = values.len();
            slots.remember(token.key, slot);
            write!(rendered, "${slot}").expect("String formatting");
        }
    }
    if let Some(plan) = batch {
        plan.fixed = std::mem::take(&mut values);
        plan.captured = captured;
    }
    if let Some(index) = positional.and_then(|seen| seen.first_unreferenced()) {
        return Err(unreferenced(query.py(), index)?);
    }
    Ok((
        Rendered::new(rendered, holes, adapt_literals),
        values,
        (!origins.0.is_empty()).then_some(origins),
    ))
}
