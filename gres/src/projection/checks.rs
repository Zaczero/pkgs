//! Execute the residual column conversions selected by the described row codecs.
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

enum Op {
    Ambiguous,
    Pass,
    Float,
    TextFloat,
    ReprDecimal,
    Bool,
    Call,
    Parse,
    Construct,
}
struct Rule {
    source: Py<PyType>,
    op: Op,
    arg: Py<PyAny>,
    literals: Option<Py<PyTuple>>,
}
pub(super) struct Column {
    nullable: bool,
    single: bool,
    label: String,
    instances: Vec<Py<PyType>>,
    rules: Vec<Rule>,
}
type RuleSpec = (Py<PyType>, String, Py<PyAny>, Option<Py<PyTuple>>);
type ColumnSpec = (bool, bool, String, Vec<Py<PyType>>, Vec<RuleSpec>);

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
        required: Vec<(usize, String)>,
        outputs: Vec<Option<ColumnSpec>>,
        keys: Option<Vec<Py<PyString>>>,
    ) -> PyResult<Self> {
        let outputs = outputs
            .into_iter()
            .map(|spec| spec.map(Column::parse).transpose())
            .collect::<PyResult<_>>()?;
        Ok(Self {
            required,
            outputs,
            keys,
        })
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for col in self.outputs.iter().flatten() {
            col.visit(visit)?;
        }
        Ok(())
    }
}

/// Residual checks for one decoded attribute, using the same operations as a column.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct ValueCheck {
    label: String,
    column: Option<Column>,
}

#[pymethods]
impl ValueCheck {
    #[new]
    #[pyo3(signature=(label, column))]
    fn new(label: String, column: Option<ColumnSpec>) -> PyResult<Self> {
        Ok(Self {
            label,
            column: column.map(Column::parse).transpose()?,
        })
    }

    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(col) = &self.column {
            col.visit(visit)?;
        }
        Ok(())
    }
}

impl ValueCheck {
    pub(crate) fn apply<'py>(&self, value: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        if let Some(col) = &self.column {
            col.apply(value)
        } else if value.is_none() {
            Err(null_field(value.py(), &self.label))
        } else {
            Ok(value)
        }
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
    fn visit(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for cls in &self.instances {
            visit.call(cls)?;
        }
        for r in &self.rules {
            visit.call(&r.source)?;
            visit.call(&r.arg)?;
            visit.call(&r.literals)?;
        }
        Ok(())
    }

    fn parse((nullable, single, label, instances, rules): ColumnSpec) -> PyResult<Self> {
        if single && rules.len() != 1 {
            return Err(PyValueError::new_err(
                "single-source plan requires one rule",
            ));
        }
        let rules = rules
            .into_iter()
            .map(Rule::parse)
            .collect::<PyResult<_>>()?;
        Ok(Self {
            nullable,
            single,
            label,
            instances,
            rules,
        })
    }
    /// PostgreSQL spells numeric in fixed decimal notation (or NaN/±Infinity).
    /// Check the original coefficient at the two double range limits, without
    /// first allocating a Python Decimal.
    pub(super) fn numeric_float<'py>(
        &self,
        py: Python<'py>,
        text: &str,
    ) -> Option<PyResult<Bound<'py, PyAny>>> {
        let [rule] = self.rules.as_slice() else {
            return None;
        };
        if !self.single
            || !self.instances.is_empty()
            || !matches!(rule.op, Op::Float)
            || rule.literals.is_some()
        {
            return None;
        }
        let value = text.parse::<f64>().ok().filter(|n| {
            (!n.is_infinite() || text.ends_with("Infinity"))
                && (*n != 0.0 || !text.bytes().any(|b| matches!(b, b'1'..=b'9')))
        });
        Some(
            value
                .map(|n| PyFloat::new(py, n).into_any())
                .ok_or_else(|| {
                    mismatch(
                        &self.label,
                        rule.source.bind(py),
                        "is outside the float range; use Decimal or cast in SQL",
                    )
                }),
        )
    }
    pub(super) fn apply<'py>(&self, value: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let py = value.py();
        if value.is_none() {
            return if self.nullable {
                Ok(value)
            } else {
                Err(null_field(py, &self.label))
            };
        }
        let snapshot;
        let ty = if self.single {
            let rule = self.rules.first().expect("single-source plan has one rule");
            rule.source.bind(py)
        } else {
            // Keep the actual input class, even if an application constructor
            // changes __class__ before raising on a free-threaded interpreter.
            snapshot =
                pyo3::sync::critical_section::with_critical_section(&value, || value.get_type());
            &snapshot
        };
        for cls in &self.instances {
            if value.is_instance(cls.bind(py))? {
                return Ok(value);
            }
        }
        let rule = if self.single {
            self.rules.first().expect("validated single source")
        } else {
            self.rules
                .iter()
                .find(|r| ty.is(r.source.bind(py)))
                .or_else(|| {
                    self.rules.iter().find(|r| {
                        let source = r.source.bind(py);
                        // Only unrestricted pass rules and nominal adapter carriers admit subclasses.
                        r.literals.is_none()
                            && !(source.is(py.get_type::<PyInt>())
                                && ty.is(py.get_type::<PyBool>()))
                            && !(source.is(py.get_type::<pyo3::types::PyDate>())
                                && value.is_instance_of::<pyo3::types::PyDateTime>())
                            && ty.is_subclass(source).unwrap_or(false)
                    })
                })
                .ok_or_else(|| {
                    mismatch(
                        &self.label,
                        ty,
                        "does not match the row field type; cast in SQL or use scalar(fn)",
                    )
                })?
        };
        if matches!(rule.op, Op::Ambiguous) {
            return Err(mismatch(
                &self.label,
                ty,
                "makes this union ambiguous; cast in SQL or use scalar(fn)",
            ));
        }
        let converted = rule.convert(value).map_err(|e| {
            if e.is_instance_of::<PyValueError>(py)
                || e.is_instance_of::<PyTypeError>(py)
                || (!matches!(rule.op, Op::Construct) && e.is_instance_of::<PyArithmeticError>(py))
            {
                let error = mismatch(
                    &self.label,
                    ty,
                    "cannot be converted; cast in SQL or use scalar(fn)",
                );
                error.set_cause(py, Some(e));
                error
            } else {
                e
            }
        })?;
        if let Some(literals) = &rule.literals {
            for literal in literals.bind(py).iter_borrowed() {
                if converted.get_type().is(literal.get_type()) && converted.eq(literal)? {
                    return Ok(converted);
                }
            }
            return Err(mismatch(
                &self.label,
                ty,
                "is not a member of the Literal; use a matching annotation",
            ));
        }
        Ok(converted)
    }
}

impl Rule {
    fn parse((source, name, arg, literals): RuleSpec) -> PyResult<Self> {
        let op = match name.as_str() {
            "ambiguous" => Op::Ambiguous,
            "pass" => Op::Pass,
            "float" => Op::Float,
            "text_float" => Op::TextFloat,
            "repr_decimal" => Op::ReprDecimal,
            "bool" => Op::Bool,
            "parse" => Op::Parse,
            "call" => Op::Call,
            "construct" => Op::Construct,
            _ => return Err(PyValueError::new_err("unknown column conversion")),
        };
        Ok(Self {
            source,
            op,
            arg,
            literals,
        })
    }
    fn convert<'py>(&self, value: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let py = value.py();
        match self.op {
            Op::Ambiguous => unreachable!("ambiguity is reported with the column label"),
            Op::Pass => Ok(value),
            Op::Construct => {
                let cls = self.arg.bind(py);
                let result = cls.call1((value,))?;
                if result.is_instance(cls)? {
                    Ok(result)
                } else {
                    Err(PyTypeError::new_err(
                        "constructor returned a different type",
                    ))
                }
            },
            Op::Parse => self
                .arg
                .bind(py)
                .call1((value.call_method0(pyo3::intern!(py, "strip"))?,)),
            Op::Call => self.arg.bind(py).call1((value,)),
            Op::ReprDecimal => self.arg.bind(py).call1((value.repr()?,)),
            Op::Float | Op::TextFloat => {
                let number = if matches!(self.op, Op::TextFloat) {
                    self.arg
                        .bind(py)
                        .call1((value.call_method0(pyo3::intern!(py, "strip"))?,))?
                } else {
                    value
                };
                let n = if !number.is_instance_of::<PyInt>()
                    && number
                        .call_method0(pyo3::intern!(py, "is_nan"))?
                        .is_truthy()?
                {
                    f64::NAN
                } else {
                    number.extract::<f64>()?
                };
                if (n.is_infinite()
                    && number
                        .call_method0(pyo3::intern!(py, "is_finite"))?
                        .is_truthy()?)
                    || (n == 0.0 && number.is_truthy()?)
                {
                    return Err(PyValueError::new_err("outside float range"));
                }
                Ok(PyFloat::new(py, n).into_any())
            },
            Op::Bool => {
                let s = value
                    .call_method0(pyo3::intern!(py, "strip"))?
                    .cast::<PyString>()?
                    .to_str()?
                    .to_ascii_lowercase();
                let b = match s.as_str() {
                    "t" | "tr" | "tru" | "true" | "y" | "ye" | "yes" | "on" | "1" => true,
                    "f" | "fa" | "fal" | "fals" | "false" | "n" | "no" | "of" | "off" | "0" => {
                        false
                    },
                    _ => return Err(PyValueError::new_err("invalid boolean spelling")),
                };
                Ok(PyBool::new(py, b).to_owned().into_any())
            },
        }
    }
}
