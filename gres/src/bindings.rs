//! Lower one textual SQL fragment to PostgreSQL wire slots. Only referenced objects cross into the value list.
use std::collections::HashMap;
use std::fmt::Write as _;

use pyo3::exceptions::{PyIndexError, PyKeyError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType};

use crate::failure::Failure;
use crate::literal::{self, Hole, Rendered};
use crate::value_protocol::Collection;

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
    Expression(usize, String),
}
impl Origins {
    fn record(
        &mut self,
        slot: usize,
        key: Key<'_>,
        labels: Option<&Bound<'_, PyTuple>>,
    ) -> PyResult<()> {
        let origin = match key {
            Key::Index(i) => {
                if let Some(labels) = labels {
                    let label = labels.get_borrowed_item(i)?;
                    let label = label.cast::<PyString>()?;
                    let label = label.to_str()?;
                    if !label.is_empty() {
                        self.0.push((slot, Origin::Expression(i, label.to_owned())));
                        return Ok(());
                    }
                }
                if i == slot {
                    return Ok(());
                }
                Origin::Index(i)
            },
            Key::Name(name) => Origin::Name(name.to_owned()),
        };
        self.0.push((slot, origin));
        Ok(())
    }
    fn get(&self, slot: usize) -> Option<&Origin> {
        let i = self.0.binary_search_by_key(&slot, |v| v.0).ok()?;
        self.0.get(i).map(|v| &v.1)
    }
    pub(crate) fn label(
        origins: Option<&Self>,
        slot: usize,
        error: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        origins.and_then(|m| m.get(slot)).map_or_else(
            || Key::Index(slot).label(error),
            |origin| origin.label(error),
        )
    }
    pub(crate) fn owned(origins: Option<&Self>, slot: usize) -> Origin {
        origins
            .and_then(|m| m.get(slot))
            .cloned()
            .unwrap_or(Origin::Index(slot))
    }
}
impl Origin {
    pub(crate) fn label(&self, error: &Bound<'_, PyAny>) -> PyResult<()> {
        match self {
            Self::Name(name) => Key::Name(name).label(error),
            Self::Index(i) => Key::Index(*i).label(error),
            Self::Expression(i, label) => {
                let position = i.wrapping_add(1);
                error.setattr("_parameter_position", position)?;
                label_message(error, &format!("${position} {{{label}}}"))
            },
        }
    }
}
impl Key<'_> {
    /// Attach a textual placeholder to a parameter error and lead its message with it.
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
        label_message(error, &placeholder)
    }
}
fn label_message(error: &Bound<'_, PyAny>, placeholder: &str) -> PyResult<()> {
    let message = error.getattr("args")?.get_item(0)?.str()?;
    error.setattr("args", (format!("{placeholder}: {message}"),))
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
    while let Some(&c) = s.split_off_first() {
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
    positional: Option<usize>,
    owner: usize,
    style: Option<Style>,
    interpolation: usize,
    captured: bool,
    labels: Option<Bound<'py, PyTuple>>,
    type_only: bool,
    literal: Option<(usize, usize, literal::Input)>,
}
impl<'py> Frame<'py> {
    fn new(
        text: PyBackedStr,
        params: Option<Bound<'py, PyAny>>,
        owner: usize,
        capture: &Bound<'py, PyAny>,
    ) -> PyResult<Self> {
        let captured = !capture.is(PyBool::new(capture.py(), false));
        if !captured && text.as_bytes().contains(&0) {
            return Err(encoding("SQL contains NUL"));
        }
        let positional = match &params {
            Some(p) => match Collection::of(p)? {
                Some(Collection::Sequence) => Some(p.len()?),
                Some(Collection::Mapping) => None,
                None => {
                    return Err(pyo3::exceptions::PyTypeError::new_err(
                        "query parameters must be a mapping or a sequence of values; write (value,) for a single parameter",
                    ));
                },
            },
            None => None,
        };
        Ok(Self {
            text,
            cursor: 0,
            params,
            positional,
            owner,
            style: None,
            interpolation: 0,
            captured,
            labels: capture.cast_exact::<PyTuple>().ok().cloned(),
            type_only: false,
            literal: None,
        })
    }
}
/// A placeholder is resolved once per fragment. Data reuses its wire position;
/// SQL structure must be rendered at each occurrence, using the original object.
#[derive(Clone)]
enum Slot<'py> {
    Wire(usize),
    Sql(Bound<'py, PyAny>),
}
#[derive(Default)]
struct Slots<'py> {
    // The normal $1, $2, ... prefix already names its wire slots. Only reordered
    // or fragment-shifted positions need entries in the sparse map.
    ordered: usize,
    names: HashMap<String, Slot<'py>>,
    positions: HashMap<usize, Slot<'py>>,
}
impl<'py> Slots<'py> {
    fn get(&self, key: Key<'_>) -> Option<Slot<'py>> {
        match key {
            Key::Name(name) => self.names.get(name).cloned(),
            Key::Index(i) if i < self.ordered => Some(Slot::Wire(i.wrapping_add(1))),
            Key::Index(i) => self.positions.get(&i).cloned(),
        }
    }
    fn remember(&mut self, key: Key<'_>, slot: Slot<'py>) {
        match (key, slot) {
            (Key::Name(name), slot) => {
                self.names.insert(name.to_owned(), slot);
            },
            (Key::Index(i), Slot::Wire(n)) if i == self.ordered && i.wrapping_add(1) == n => {
                self.ordered = n;
            },
            (Key::Index(i), slot) => {
                self.positions.insert(i, slot);
            },
        }
    }
    /// Direct calls have already required a value for each reference. Reusable
    /// SQL can have missing defaults, but its positions must still be contiguous.
    fn check_positions(&self, py: Python<'_>, supplied: usize) -> PyResult<()> {
        let distinct = self.ordered.wrapping_add(self.positions.len());
        if let Some(i) =
            (self.ordered..supplied.max(distinct)).find(|i| !self.positions.contains_key(i))
        {
            if i < supplied {
                return Err(unreferenced(py, i)?);
            }
            let err = binding_error(py, "numbered placeholders must not skip a position")?;
            Key::Index(i).label(err.value(py))?;
            return Err(err);
        }
        Ok(())
    }
}
/// A repeatable statement has one row of fixed child values and root slots selected by
/// the same lexer as an ordinary query. No SQL text or child binding is revisited per set.
#[pyclass(frozen, module = "gres._lib")]
#[derive(Default)]
pub(crate) struct BatchSlots {
    live: Vec<(usize, SlotKey, bool)>,
    fixed_names: Vec<Py<PyString>>,
    positional_structure: bool,
    fixed: Vec<Py<PyAny>>,
    style: Option<Style>,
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
    fn by_index(self, index: usize, len: usize) -> PyResult<Option<Bound<'py, PyAny>>> {
        if index >= len {
            return Ok(None);
        }
        let (item, py) = match self {
            Self::Tuple(tuple) => return Ok(Some(tuple.get_borrowed_item(index)?.to_owned())),
            Self::List(list) => (list.get_item(index), list.py()),
            Self::Dict(_) => unreachable!("named parameter container"),
            Self::Other(obj) => (obj.get_item(index), obj.py()),
        };
        match item {
            Err(err) if err.is_instance_of::<PyIndexError>(py) => Ok(None),
            result => result.map(Some),
        }
    }
    fn by_name<K: IntoPyObject<'py>>(self, key: K) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self {
            Self::Dict(dict) => dict.get_item(key),
            // Only a missing key permits a prepared statement to use its default.
            Self::Other(obj) => match obj.get_item(key) {
                Err(err) if err.is_instance_of::<PyKeyError>(obj.py()) => Ok(None),
                result => result.map(Some),
            },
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
        for name in &self.fixed_names {
            visit.call(name)?;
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
        let Some(collection) = Collection::of(bundle)? else {
            return Err(binding_error(
                py,
                "params must be a mapping or a sequence of values",
            )?);
        };
        if self.style == Some(Style::Captured) {
            if !bundle.is_empty()? {
                return Err(binding_error(
                    py,
                    "params must be empty: captured SQL has no externally rebindable parameters",
                )?);
            }
            return self.defaults(py);
        }
        let named = matches!(collection, Collection::Mapping);
        if !self.live.is_empty() && (self.style == Some(Style::Named)) != named {
            return Err(binding_error(
                py,
                if self.style == Some(Style::Named) {
                    "params must be a mapping for named placeholders"
                } else {
                    "params must be a sequence for numbered placeholders"
                },
            )?);
        }
        let supplied = if named {
            // Unused names are allowed. Names that selected SQL are not unused.
            for name in &self.fixed_names {
                let name = name.bind(py);
                if bundle.contains(name)? {
                    let err = binding_error(
                        py,
                        "omit this key: SQL structure is fixed before execution",
                    )?;
                    Key::Name(name.to_str()?).label(err.value(py))?;
                    return Err(err);
                }
            }
            0
        } else {
            let supplied = bundle.len()?;
            if supplied > self.live.len() {
                // Compact replacement positions need not be SQL placeholder numbers.
                if self.positional_structure {
                    let err = binding_error(py, "too many positional values")?;
                    let expected = self.live.len();
                    let message = format!(
                        "expected {expected} positional values, received {supplied}; omit fixed SQL structure"
                    );
                    err.value(py).setattr("args", (message,))?;
                    return Err(err);
                }
                return Err(unreferenced(py, self.live.len())?);
            }
            supplied
        };
        let mut values: Vec<_> = self.fixed.iter().map(|v| v.clone_ref(py)).collect();
        let bundle = Bundle::new(bundle);
        for (offset, (index, key, default)) in self.live.iter().enumerate() {
            match match key {
                SlotKey::Name(name) => bundle.by_name(name.bind(py)),
                SlotKey::Index(_) => bundle.by_index(offset, supplied),
            }? {
                Some(value) => {
                    *values
                        .get_mut(*index)
                        .expect("slot selected during binding") = value.unbind();
                },
                None => {
                    if !named || !*default {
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
        (self.style == Some(Style::Numbered)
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
    capture: &Bound<'py, PyAny>,
    adapt_literals: bool,
    mut batch: Option<&mut BatchSlots>,
) -> PyResult<(Rendered, Vec<Py<PyAny>>, Option<Origins>)> {
    let py = query.py();
    let root_bundle = params.map(Bundle::new);
    let mut frame = Frame::new(sql, params.cloned(), 0, capture)?;
    let captured = frame.captured;
    let mut parents = Vec::new();
    let mut rendered = String::with_capacity(frame.text.len());
    let mut holes = Vec::new();
    let mut values = Vec::new();
    let mut owners = HashMap::<usize, (Bound<'py, PyAny>, Slots<'py>, Bound<'py, PyAny>)>::new();
    let mut origins = Origins::default();
    let mut root_slots = Slots::default();
    let mut active = std::collections::HashSet::new();
    loop {
        let slots = if frame.owner == 0 {
            &mut root_slots
        } else {
            &mut owners.get_mut(&frame.owner).expect("live fragment owner").1
        };
        let source = frame
            .text
            .get(frame.cursor..)
            .expect("cursor at token boundary");
        let Some(token) = reference(source, standard, frame.interpolation)? else {
            if frame.captured && source.as_bytes().contains(&0) {
                return Err(encoding("interpolation inside SQL quotes or comments"));
            }
            if !frame.captured {
                slots.check_positions(py, frame.positional.unwrap_or_default())?;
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
        if frame.style.is_some_and(|style| style != token.style) {
            return Err(encoding("use one parameter style per SQL fragment"));
        }
        let live = batch.is_some() && frame.owner == 0 && !frame.captured;
        let bundle = frame.params.as_ref();
        if !live && bundle.is_none() {
            return Err(token.key.missing(py)?);
        }
        if frame.style.is_none()
            && let Some(b) = bundle
            && (token.style == Style::Named) != frame.positional.is_none()
            && !(live && b.is_empty()?)
        {
            return Err(binding_error(
                py,
                if token.style == Style::Named {
                    "params must be a mapping for named placeholders"
                } else {
                    "params must be a sequence for numbered placeholders"
                },
            )?);
        }
        frame.style = Some(token.style);
        if token.style == Style::Captured {
            frame.interpolation = frame.interpolation.wrapping_add(1);
        }
        // The root template and composed statements visit each interpolation
        // exactly once. Nested fragments can recur, including captured children.
        let reusable = frame.owner != 0 || !frame.captured;
        let known = if reusable { slots.get(token.key) } else { None };
        let remember = known.is_none() && !frame.captured;
        let value = match known {
            Some(Slot::Wire(slot)) => {
                if frame.type_only {
                    return Err(Failure::Shape("SQL type expression cannot bind a value")
                        .python(false, false));
                }
                write!(rendered, "${slot}").expect("String formatting");
                continue;
            },
            Some(Slot::Sql(value)) => Some(value),
            None => {
                let bundle = if frame.owner == 0 {
                    root_bundle
                } else {
                    bundle.map(Bundle::new)
                };
                match (bundle, token.key, frame.positional) {
                    (Some(b), Key::Name(name), None) => b.by_name(name)?,
                    (Some(b), Key::Index(i), Some(len)) => b.by_index(i, len)?,
                    _ => None,
                }
            },
        };
        if !live && value.is_none() {
            return Err(token.key.missing(py)?);
        }
        let default = value.is_some();
        let value = value.unwrap_or_else(|| py.None().into_bound(py));
        // Exact built-in data cannot be a fragment or dispatch a user __class__
        // hook. Subclasses and other objects keep the checked structural path.
        let plain = value.is_none()
            || value.is_exact_instance_of::<PyInt>()
            || value.is_exact_instance_of::<PyBool>()
            || value.is_exact_instance_of::<PyFloat>()
            || value.is_exact_instance_of::<PyString>()
            || value.is_exact_instance_of::<PyBytes>();
        let atom = value.is_exact_instance(literal_atom);
        let is_template = template.is_some_and(|ty| value.is_exact_instance(ty));
        let fragment = !plain && (atom || is_template || value.is_instance(query)?);
        let quoted_name = !plain && !fragment && value.is_instance(identifier)?;
        if !fragment && !quoted_name {
            if frame.type_only {
                return Err(
                    Failure::Shape("SQL type expression cannot bind a value").python(false, false)
                );
            }
            if live && let Some(plan) = batch.as_deref_mut() {
                let key = match token.key {
                    Key::Name(n) => SlotKey::Name(n.into_pyobject(py)?.unbind()),
                    Key::Index(i) => SlotKey::Index(i),
                };
                plan.live.push((values.len(), key, default));
            }
            origins.record(values.len(), token.key, frame.labels.as_ref())?;
            values.push(value.unbind());
            let slot = values.len();
            if reusable {
                slots.remember(token.key, Slot::Wire(slot));
            }
            write!(rendered, "${slot}").expect("String formatting");
            continue;
        }
        if remember {
            slots.remember(token.key, Slot::Sql(value.clone()));
            if live && let Some(plan) = batch.as_deref_mut() {
                match token.key {
                    Key::Name(name) => plan.fixed_names.push(name.into_pyobject(py)?.unbind()),
                    Key::Index(_) => plan.positional_structure = true,
                }
            }
        }
        if quoted_name {
            let quoted = identifier
                .call_method1(intern!(py, "_sql"), (value,))?
                .extract::<PyBackedStr>()?;
            rendered.push(' ');
            rendered.push_str(&quoted);
            rendered.push(' ');
            continue;
        }
        let mut pending = None;
        let value = if atom {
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
            &record.2.getattr(intern!(py, "_captured"))?,
        )?;
        child.type_only =
            frame.type_only || record.2.getattr(intern!(py, "_type_only"))?.is_truthy()?;
        rendered.push(' ');
        child.literal = pending.map(|(at, value)| (at, rendered.len(), value));
        parents.push(std::mem::replace(&mut frame, child));
    }
    if let Some(plan) = batch {
        // Replacement rows contain only the outer data positions, in source order.
        // Keep the wire destination and original diagnostic label alongside each.
        plan.style = if captured {
            Some(Style::Captured)
        } else {
            frame.style
        };
        if plan.style == Some(Style::Numbered) && !root_slots.positions.is_empty() {
            plan.live.sort_unstable_by_key(|(_, key, _)| match key {
                SlotKey::Index(i) => *i,
                SlotKey::Name(_) => unreachable!("numbered parameter plan"),
            });
        }
        plan.fixed = std::mem::take(&mut values);
    }
    Ok((
        Rendered::new(rendered, holes, adapt_literals),
        values,
        (!origins.0.is_empty()).then_some(origins),
    ))
}
