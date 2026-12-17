//! Execute the residual column conversions selected by the described row codecs.
use pyo3::IntoPyObjectExt as _;
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyArithmeticError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString, PyTuple, PyType};

#[cold]
pub(super) fn null_field(py: Python<'_>, label: &str) -> PyErr {
    mismatch(
        label,
        &py.None().bind(py).get_type(),
        "is not valid for a nonnullable field; use T | None",
    )
}

/// One result column or live PostgreSQL composite attribute.
pub(crate) struct Column {
    label: String,
    // Absent when a known carrier only needs to reject null.
    plan: Option<Plan>,
}
struct Plan {
    nullable: bool,
    // A single, known non-matching source needs no instance test or type snapshot.
    source: Option<Py<PyType>>,
    targets: Box<[Target]>,
    // At most two exact source classes can widen after a dynamic union miss.
    widen: Box<[(Py<PyType>, usize)]>,
    direct: Option<Direct>,
    widen_on_miss: bool,
}
struct Target {
    class: Py<PyType>,
    excluded: Option<Py<PyType>>,
    literals: Option<Py<PyTuple>>,
}
/// Exact builtins that can consume native storage without an intermediate Python object.
#[derive(Clone, Copy)]
pub(super) enum Direct {
    Int,
    Float,
    Bool,
    Str,
}
type TargetSpec = (Py<PyType>, Option<Py<PyType>>, Option<Py<PyTuple>>);
type PlanSpec = (
    bool,
    Option<Py<PyType>>,
    Vec<TargetSpec>,
    Vec<(Py<PyType>, usize)>,
);
pub(crate) type ColumnSpec = (String, Option<PlanSpec>);
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct RowChecks {
    pub(super) required: Vec<(usize, String)>,
    /// Empty when no Python value needs examining, including all-pass typed rows.
    pub(super) outputs: Vec<Option<Column>>,
    pub(super) keys: Option<Vec<Py<PyString>>>,
}

#[pymethods]
impl RowChecks {
    #[new]
    #[pyo3(signature=(required, outputs, keys=None))]
    fn new(
        py: Python<'_>,
        required: Vec<(usize, String)>,
        outputs: Vec<Option<ColumnSpec>>,
        keys: Option<Vec<Py<PyString>>>,
    ) -> PyResult<Self> {
        let outputs = outputs
            .into_iter()
            .map(|spec| spec.map(|s| Column::parse(py, s)).transpose())
            .collect::<PyResult<_>>()?;
        Ok(Self {
            required,
            outputs,
            keys,
        })
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(keys) = &self.keys {
            for key in keys {
                visit.call(key)?;
            }
        }
        for col in self.outputs.iter().flatten() {
            col.visit(visit)?;
        }
        Ok(())
    }
}

#[cold]
fn mismatch(label: &str, ty: &Bound<'_, PyType>, hint: &str) -> PyErr {
    let py = ty.py();
    let result = || -> PyResult<PyErr> {
        let err = py
            .import("gres.errors")?
            .getattr("DecodingError")?
            .call1((format!("{}; decoded {} value {hint}", label, ty.name()?),))?;
        err.setattr("_python_type", ty)?;
        err.setattr("_dispatch_state", "possibly_sent")?;
        err.setattr("_connection_invalidated", false)?;
        Ok(PyErr::from_value(err))
    };
    result().unwrap_or_else(std::convert::identity)
}
impl Column {
    pub(crate) fn parse(py: Python<'_>, (label, spec): ColumnSpec) -> PyResult<Self> {
        let plan = if let Some((nullable, source, specs, widen)) = spec {
            if source.is_some() && specs.len() != 1 {
                return Err(PyValueError::new_err(
                    "a known conversion requires one target",
                ));
            }
            let direct = match specs.as_slice() {
                [(cls, _, None)] if source.is_some() => Direct::for_class(cls.bind(py)),
                _ => None,
            };
            // Only exact int and float can widen, and their only other base is
            // object. A custom metaclass can still recognize the value first.
            let widen_on_miss = !widen.is_empty()
                && specs.iter().all(|(cls, ..)| {
                    let cls = cls.bind(py);
                    cls.is_exact_instance_of::<PyType>() && !cls.is(py.get_type::<PyAny>())
                });
            let targets = specs
                .into_iter()
                .map(|(class, excluded, literals)| Target {
                    class,
                    excluded,
                    literals,
                })
                .collect();
            Some(Plan {
                nullable,
                source,
                targets,
                widen: widen.into_boxed_slice(),
                direct,
                widen_on_miss,
            })
        } else {
            None
        };
        Ok(Self { label, plan })
    }
    pub(crate) fn visit(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(plan) = &self.plan {
            visit.call(&plan.source)?;
            for (source, _) in &plan.widen {
                visit.call(source)?;
            }
            for target in &plan.targets {
                visit.call(&target.class)?;
                visit.call(&target.excluded)?;
                visit.call(&target.literals)?;
            }
        }
        Ok(())
    }
    pub(crate) fn apply<'py>(&self, value: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        if value.is_none() {
            if self.plan.as_ref().is_some_and(|p| p.nullable) {
                return Ok(value);
            }
            return Err(null_field(value.py(), &self.label));
        }
        match &self.plan {
            Some(plan) => plan.apply(value, &self.label),
            None => Ok(value),
        }
    }
    pub(super) fn direct(&self) -> Option<Direct> {
        self.plan.as_ref()?.direct
    }
}

impl Direct {
    fn for_class(cls: &Bound<'_, PyType>) -> Option<Self> {
        let py = cls.py();
        if cls.is(py.get_type::<PyInt>()) {
            Some(Self::Int)
        } else if cls.is(py.get_type::<PyFloat>()) {
            Some(Self::Float)
        } else if cls.is(py.get_type::<PyBool>()) {
            Some(Self::Bool)
        } else if cls.is(py.get_type::<PyString>()) {
            Some(Self::Str)
        } else {
            None
        }
    }
    pub(super) fn integer(self, py: Python<'_>, n: i64) -> Option<PyResult<Bound<'_, PyAny>>> {
        match self {
            // Both int → float conversions round once, with ties to even.
            Self::Float => Some((n as f64).into_bound_py_any(py)),
            Self::Bool => Some((n != 0).into_bound_py_any(py)),
            Self::Str => Some(
                n.format_into(&mut std::fmt::NumBuffer::new())
                    .into_bound_py_any(py),
            ),
            Self::Int => None,
        }
    }
    pub(super) fn boolean(self, py: Python<'_>, b: bool) -> Option<PyResult<Bound<'_, PyAny>>> {
        match self {
            Self::Int => Some(u8::from(b).into_bound_py_any(py)),
            Self::Float => Some(f64::from(b).into_bound_py_any(py)),
            Self::Str | Self::Bool => None,
        }
    }
    pub(super) fn float(self, py: Python<'_>, n: f64) -> Option<PyResult<Bound<'_, PyAny>>> {
        if matches!(self, Self::Bool) {
            return Some((n != 0.0).into_bound_py_any(py));
        }
        None
    }
    /// Text and bytes share truthiness and ASCII integer syntax. Other
    /// spellings and errors must reach Python with the original input.
    pub(super) fn bytes<'py>(
        self,
        py: Python<'py>,
        bytes: &[u8],
    ) -> Option<PyResult<Bound<'py, PyAny>>> {
        match self {
            Self::Bool => Some((!bytes.is_empty()).into_bound_py_any(py)),
            Self::Int => {
                let digits = bytes.trim_ascii();
                // Leading zeros count toward Python's integer digit limit too.
                if digits.len() > 20 {
                    return None;
                }
                Some(i64::from_ascii_bytes(digits).ok()?.into_bound_py_any(py))
            },
            Self::Float | Self::Str => None,
        }
    }
    pub(super) fn text<'py>(
        self,
        py: Python<'py>,
        text: &str,
    ) -> Option<PyResult<Bound<'py, PyAny>>> {
        match self {
            Self::Float => {
                Some(crate::numeric::finite_float(text.trim_ascii())?.into_bound_py_any(py))
            },
            Self::Int | Self::Bool => self.bytes(py, text.as_bytes()),
            Self::Str => None,
        }
    }
    /// PostgreSQL spells numeric in fixed decimal notation (or NaN/±Infinity).
    /// float(Decimal(...)) rounds this directly, including overflow and underflow.
    pub(super) fn numeric<'py>(
        self,
        py: Python<'py>,
        text: &str,
    ) -> Option<PyResult<Bound<'py, PyAny>>> {
        if !matches!(self, Self::Float) {
            return None;
        }
        Some(text.parse::<f64>().ok()?.into_bound_py_any(py))
    }
}

impl Plan {
    fn apply<'py>(&self, value: Bound<'py, PyAny>, label: &str) -> PyResult<Bound<'py, PyAny>> {
        let py = value.py();
        let snapshot;
        let (ty, wider) = if let Some(source) = &self.source {
            (source.bind(py), None)
        } else {
            // A matching class or Literal takes precedence over custom
            // __instancecheck__ hooks on other union members.
            let exact = self
                .targets
                .iter()
                .find(|t| value.is_exact_instance(t.class.bind(py)));
            if let Some(target) = exact
                && target.accepts(&value)?
            {
                return Ok(value);
            }
            // Keep the input class even when application code changes __class__
            // before raising. Never hold the critical section across a callback.
            snapshot =
                pyo3::sync::critical_section::with_critical_section(&value, || value.get_type());
            let wider = self
                .widen
                .iter()
                .find(|(source, _)| snapshot.is(source))
                .and_then(|&(_, i)| self.targets.get(i));
            if self.widen_on_miss
                && exact.is_none()
                && let Some(target) = wider
            {
                return target.construct(value, label, &snapshot);
            }
            let mut matched = exact.is_some();
            for target in &self.targets {
                let cls = target.class.bind(py);
                if snapshot.is(cls) || !value.is_instance(cls)? {
                    continue;
                }
                if let Some(excluded) = &target.excluded
                    && snapshot.is_subclass(excluded.bind(py))?
                {
                    continue;
                }
                if target.accepts(&value)? {
                    return Ok(value);
                }
                matched = true;
            }
            if matched {
                return Err(not_literal(label, &snapshot));
            }
            (&snapshot, wider)
        };
        let target = match &*self.targets {
            [target] => target,
            [] => return Err(mismatch(label, ty, "is not None")),
            _ => wider.ok_or_else(|| {
                mismatch(
                    label,
                    ty,
                    "makes this union ambiguous; cast in SQL or use scalar(fn)",
                )
            })?,
        };
        target.construct(value, label, ty)
    }
}

/// A typed column can construct from one positional value or named SQL
/// attributes. Explicit callbacks and whole-row factories own their errors.
pub(crate) fn column_constructor<'py>(
    cls: &Bound<'py, PyType>,
    result: PyResult<Bound<'py, PyAny>>,
    rejected: impl FnOnce() -> PyErr,
) -> PyResult<Bound<'py, PyAny>> {
    let py = cls.py();
    let cause = match result {
        Ok(value) if value.is_exact_instance(cls) || value.is_instance(cls)? => return Ok(value),
        Ok(_) => PyTypeError::new_err("constructor returned a different type"),
        Err(cause)
            if cause.is_instance_of::<PyValueError>(py)
                || cause.is_instance_of::<PyTypeError>(py)
                || cause.is_instance_of::<PyArithmeticError>(py) =>
        {
            cause
        },
        Err(other) => return Err(other),
    };
    let error = rejected();
    error.set_cause(py, Some(cause));
    Err(error)
}

impl Target {
    fn construct<'py>(
        &self,
        value: Bound<'py, PyAny>,
        label: &str,
        ty: &Bound<'py, PyType>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cls = self.class.bind(value.py());
        let converted = column_constructor(cls, cls.call1((value,)), || {
            mismatch(
                label,
                ty,
                "cannot be converted; cast in SQL or use scalar(fn)",
            )
        })?;
        if !self.accepts(&converted)? {
            return Err(not_literal(label, ty));
        }
        Ok(converted)
    }
    fn accepts(&self, value: &Bound<'_, PyAny>) -> PyResult<bool> {
        let Some(literals) = &self.literals else {
            return Ok(true);
        };
        let py = value.py();
        // The planner groups Literal members by exact type (1 and True differ).
        if value.is_exact_instance(self.class.bind(py)) {
            for literal in literals.bind(py).iter_borrowed() {
                if value.eq(literal)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

fn not_literal(label: &str, ty: &Bound<'_, PyType>) -> PyErr {
    mismatch(
        label,
        ty,
        "is not a member of the Literal; use a matching annotation",
    )
}
