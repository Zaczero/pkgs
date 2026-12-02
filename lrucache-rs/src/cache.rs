//! Atomic metadata publication with one immutable, GC-visible reference edge.

use std::mem;
use std::num::NonZeroU32;

use parking_lot::Mutex;
use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::MutexExt as _;
use pyo3::types::{PyInt, PyList, PyTuple};

use crate::errors::CacheError;
use crate::store::{Slot, Store};

impl From<CacheError> for PyErr {
    fn from(error: CacheError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

/// Native storage for the public LRU mapping.
#[pyclass(
    frozen,
    immutable_type,
    subclass,
    mapping,
    module = "lrucache_rs._lib",
    name = "Cache"
)]
pub(crate) struct LRUCache {
    inner: Mutex<Store>,
    references: Py<PyList>,
    maxsize: NonZeroU32,
}

struct Entry<'py> {
    slot: Slot,
    pair: Bound<'py, PyTuple>,
}

impl<'py> Entry<'py> {
    #[expect(
        unsafe_code,
        reason = "CPython comparison preserves mapping key semantics"
    )]
    fn matches_key(&self, key: &Bound<'py, PyAny>) -> PyResult<bool> {
        let stored = self.pair.get_borrowed_item(0)?;
        if stored.is(key) {
            return Ok(true);
        }
        // SAFETY: both objects are live through this call on the attached thread.
        // Rich comparison may run Python, so this must run outside the store lock.
        match unsafe { ffi::PyObject_RichCompareBool(stored.as_ptr(), key.as_ptr(), ffi::Py_EQ) } {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(PyErr::fetch(key.py())),
        }
    }
}

enum Candidates<'py> {
    Empty,
    One(Entry<'py>),
    Many(Vec<Entry<'py>>),
}

impl<'py> Candidates<'py> {
    const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn push(&mut self, entry: Entry<'py>) {
        match self {
            Self::Empty => *self = Self::One(entry),
            Self::Many(entries) => entries.push(entry),
            Self::One(_) => {
                let Self::One(first) = mem::replace(self, Self::Empty) else {
                    unreachable!("matched Self::One")
                };
                *self = Self::Many(vec![first, entry]);
            },
        }
    }

    fn find_matching(self, key: &Bound<'py, PyAny>) -> PyResult<Option<Entry<'py>>> {
        match self {
            Self::Empty => Ok(None),
            Self::One(entry) => {
                if entry.matches_key(key)? {
                    Ok(Some(entry))
                } else {
                    Ok(None)
                }
            },
            Self::Many(entries) => {
                for entry in entries {
                    if entry.matches_key(key)? {
                        return Ok(Some(entry));
                    }
                }
                Ok(None)
            },
        }
    }
}

#[derive(Clone, Copy)]
enum Action<'a, 'py> {
    Read { touch: bool },
    Set(&'a Bound<'py, PyAny>),
    SetDefault(&'a Bound<'py, PyAny>),
    Remove,
}

enum CommitPlan<'py> {
    Miss,
    Read {
        slot: Slot,
        pair: Bound<'py, PyTuple>,
        touch: bool,
    },
    Touch(Slot),
    Replace {
        slot: Slot,
        pair: Bound<'py, PyTuple>,
        previous: Bound<'py, PyTuple>,
    },
    Remove {
        slot: Slot,
        pair: Bound<'py, PyTuple>,
    },
    Insert {
        pair: Bound<'py, PyTuple>,
        return_pair: bool,
    },
}

impl LRUCache {
    fn entry<'py>(&self, py: Python<'py>, slot: Slot) -> Entry<'py> {
        Entry {
            slot,
            pair: self
                .references
                .bind(py)
                .get_item(slot.as_inner() as usize)
                .expect("fixed reference slot")
                .cast_into()
                .expect("occupied reference slot"),
        }
    }

    fn write(&self, py: Python<'_>, slot: Slot, pair: &Bound<'_, PyAny>) {
        // The outgoing pair is pinned by the caller until after unlocking.
        self.references
            .bind(py)
            .set_item(slot.as_inner() as usize, pair)
            .expect("fixed reference slot");
    }

    /// Project entries while the metadata lock keeps their reference slots stable.
    /// The projection must not call Python or release a last reference.
    fn snapshot<'py, T>(
        &self,
        py: Python<'py>,
        project: impl Fn(Bound<'py, PyTuple>) -> T,
    ) -> Vec<T> {
        let guard = self.inner.lock_py_attached(py);
        guard
            .indices()
            .map(|slot| project(self.entry(py, slot).pair))
            .collect()
    }

    fn access<'py>(
        &self,
        key: &Bound<'py, PyAny>,
        action: Action<'_, 'py>,
    ) -> PyResult<Option<Py<PyTuple>>> {
        let py = key.py();
        let hash = key.hash()?;
        loop {
            let (revision, candidates) = {
                let mut guard = self.inner.lock_py_attached(py);
                let mut hit = None;
                let mut candidates = Candidates::Empty;
                for slot in guard.candidates(hash) {
                    let entry = self.entry(py, slot);
                    if matches!(action, Action::Read { .. } | Action::SetDefault(_))
                        && entry
                            .pair
                            .get_borrowed_item(0)
                            .expect("entry pairs contain a key and value")
                            .is(key)
                    {
                        hit = Some(entry);
                        break;
                    }
                    candidates.push(entry);
                }
                if let Some(entry) = hit {
                    if matches!(action, Action::Read { touch: true } | Action::SetDefault(_)) {
                        guard.touch(entry.slot);
                    }
                    let pair = entry.pair.unbind();
                    drop(guard);
                    drop(candidates);
                    return Ok(Some(pair));
                }
                if candidates.is_empty() && matches!(action, Action::Read { .. } | Action::Remove) {
                    return Ok(None);
                }
                (guard.revision(), candidates)
            };
            let found = candidates.find_matching(key)?;
            let plan = match (found, action) {
                (Some(entry), Action::Read { touch }) => CommitPlan::Read {
                    slot: entry.slot,
                    pair: entry.pair,
                    touch,
                },
                (Some(entry), Action::SetDefault(_)) => CommitPlan::Read {
                    slot: entry.slot,
                    pair: entry.pair,
                    touch: true,
                },
                (Some(entry), Action::Set(value)) => {
                    if entry.pair.get_borrowed_item(1)?.is(value) {
                        CommitPlan::Touch(entry.slot)
                    } else {
                        CommitPlan::Replace {
                            slot: entry.slot,
                            pair: (entry.pair.get_item(0)?, value).into_pyobject(py)?,
                            previous: entry.pair,
                        }
                    }
                },
                (Some(entry), Action::Remove) => CommitPlan::Remove {
                    slot: entry.slot,
                    pair: entry.pair,
                },
                (None, Action::Read { .. } | Action::Remove) => CommitPlan::Miss,
                (None, Action::Set(value)) => CommitPlan::Insert {
                    pair: (key, value).into_pyobject(py)?,
                    return_pair: false,
                },
                (None, Action::SetDefault(value)) => CommitPlan::Insert {
                    pair: (key, value).into_pyobject(py)?,
                    return_pair: true,
                },
            };
            let mut retired = None;
            let mut guard = self.inner.lock_py_attached(py);
            if guard.revision() != revision {
                drop(guard);
                continue;
            }
            let result = match plan {
                CommitPlan::Miss => None,
                CommitPlan::Read { slot, pair, touch } => {
                    if touch {
                        guard.touch(slot);
                    }
                    Some(pair.unbind())
                },
                CommitPlan::Touch(slot) => {
                    guard.touch(slot);
                    None
                },
                CommitPlan::Replace {
                    slot,
                    pair,
                    previous,
                } => {
                    retired = Some(Entry {
                        slot,
                        pair: previous,
                    });
                    self.write(py, slot, pair.as_any());
                    guard.changed_value(slot);
                    None
                },
                CommitPlan::Remove { slot, pair } => {
                    guard.remove(slot);
                    self.write(py, slot, py.None().bind(py));
                    Some(pair.unbind())
                },
                CommitPlan::Insert { pair, return_pair } => {
                    #[cfg(debug_assertions)]
                    let insertion = guard.insertion_slot();
                    let slot = if guard.is_full() {
                        let lru = guard.lru().expect("full store has tail");
                        retired = Some(self.entry(py, lru));
                        guard.replace_lru(hash)
                    } else {
                        guard.insert(hash)
                    };
                    #[cfg(debug_assertions)]
                    debug_assert_eq!(slot, insertion);
                    self.write(py, slot, pair.as_any());
                    return_pair.then(|| pair.unbind())
                },
            };
            drop(guard);
            drop(retired);
            return Ok(result);
        }
    }
}

#[pymethods]
impl LRUCache {
    #[new]
    /// Create native storage for the given positive cache capacity.
    ///
    /// Parameters
    /// ----------
    /// maxsize : int
    ///     Positive maximum entry count within the native index range.
    ///
    /// Returns
    /// -------
    /// Cache
    ///     Initialized native storage for the public Python mapping.
    ///
    /// Raises
    /// ------
    /// ValueError
    ///     If ``maxsize`` is nonpositive or exceeds the native capacity limit.
    /// TypeError
    ///     If ``maxsize`` is not an integer.
    fn new(py: Python<'_>, maxsize: &Bound<'_, PyInt>) -> PyResult<Self> {
        if maxsize.le(0)? {
            return Err(CacheError::MaxsizeMustBePositive.into());
        }
        if maxsize.gt(crate::store::MAX_CAPACITY)? {
            return Err(CacheError::MaxsizeTooLarge.into());
        }
        let maxsize = NonZeroU32::new(maxsize.extract()?).expect("positive capacity");
        Ok(Self {
            inner: Mutex::new(py.detach(|| Store::new(maxsize))),
            references: PyList::new(
                py,
                std::iter::repeat_n(py.None().bind(py), maxsize.get() as usize),
            )?
            .unbind(),
            maxsize,
        })
    }

    #[expect(clippy::same_name_method, reason = "PyO3 requires the GC slot name")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // Like an immutable tuple, this edge never needs clearing: the mutable
        // list breaks unreachable cycles. Traversal never waits on the mutex,
        // including when another thread holds it while reattaching to Python.
        visit.call(&self.references)
    }

    fn __len__(&self, py: Python<'_>) -> usize {
        self.inner.lock_py_attached(py).len()
    }

    fn __contains__(&self, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        self.access(key, Action::Read { touch: false })
            .map(|entry| entry.is_some())
    }

    #[pyo3(name = "_get")]
    fn get_entry(&self, key: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyTuple>>> {
        self.access(key, Action::Read { touch: true })
    }

    #[pyo3(name = "_peek")]
    fn peek_entry(&self, key: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyTuple>>> {
        self.access(key, Action::Read { touch: false })
    }

    #[pyo3(name = "_set")]
    fn set_entry<'py>(&self, key: &Bound<'py, PyAny>, value: &Bound<'py, PyAny>) -> PyResult<()> {
        self.access(key, Action::Set(value))?;
        Ok(())
    }

    #[pyo3(name = "_setdefault")]
    fn setdefault_entry<'py>(
        &self,
        key: &Bound<'py, PyAny>,
        value: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyTuple>> {
        Ok(self
            .access(key, Action::SetDefault(value))?
            .expect("setdefault inserts or finds a pair"))
    }

    #[pyo3(name = "_remove")]
    fn remove_entry(&self, key: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyTuple>>> {
        self.access(key, Action::Remove)
    }

    /// Remove all entries before running any retired key or value finalizers.
    ///
    /// Returns
    /// -------
    /// None
    ///     Finalizers may insert new entries after the clear commits.
    fn clear(&self, py: Python<'_>) {
        let mut guard = self.inner.lock_py_attached(py);
        let retired = guard
            .indices()
            .map(|slot| self.entry(py, slot))
            .collect::<Vec<_>>();
        guard.clear();
        let none = py.None();
        for entry in &retired {
            self.write(py, entry.slot, none.bind(py));
        }
        drop(guard);
        drop(retired);
    }

    #[pyo3(name = "_popitem")]
    fn pop_entry(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        let mut guard = self.inner.lock_py_attached(py);
        let slot = guard.lru()?;
        let entry = self.entry(py, slot);
        guard.remove(slot);
        self.write(py, slot, py.None().bind(py));
        drop(guard);
        Some(entry.pair.unbind())
    }

    #[pyo3(name = "_snapshot_entries")]
    fn snapshot_entries(&self, py: Python<'_>) -> Vec<Py<PyTuple>> {
        self.snapshot(py, Bound::unbind)
    }

    #[pyo3(name = "_snapshot_elements")]
    #[pyo3(signature = (*, values))]
    fn snapshot_elements(&self, py: Python<'_>, values: bool) -> Vec<Py<PyAny>> {
        let index = usize::from(values);
        self.snapshot(py, |pair| {
            pair.get_borrowed_item(index)
                .expect("entry pairs contain a key and value")
                .to_owned()
                .unbind()
        })
    }

    #[getter]
    /// The configured maximum number of entries.
    ///
    /// Returns
    /// -------
    /// int
    ///     The positive entry capacity.
    const fn maxsize(&self) -> usize {
        self.maxsize.get() as usize
    }

    fn __repr__(&self, py: Python<'_>) -> String {
        let len = self.inner.lock_py_attached(py).len();
        format!("LRUCache(maxsize={}, currsize={len})", self.maxsize.get())
    }
}
