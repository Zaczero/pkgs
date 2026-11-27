//! Lazy row iterator for `ListArray`, kept beside the cohesive list-array module.

use crate::py::list_array::{ListArray, RowIterState, pyclass};

/// Lazy row iterator for [`ListArray`].
#[pyclass(
    name = "ListArrayIterator",
    module = "gometry",
    frozen,
    immutable_type,
    freelist = 4
)]
pub(crate) struct ListArrayIter {
    source: ListArray,
    state: RowIterState,
}

impl ListArrayIter {
    pub(super) const fn new(source: ListArray, reverse: bool) -> Self {
        Self {
            source,
            state: RowIterState::new(reverse),
        }
    }
}

row_iter_pymethods! {
    impl ListArrayIter {
        source: ListArray,
    }
}
