use num_bigint::BigInt;
use num_traits::{One, Zero};

use crate::ConstantValue;

/// Header and semantic enum lowering share this progression: an explicit integer
/// on a plain enum sets the next implicit to `n + 1`; `enum_flags` implicit
/// values continue at the next bit above the preceding value. Pending and failed
/// predecessors keep omitted members pending or failed; they never fall back to a
/// member ordinal.
#[derive(Clone, Debug)]
pub struct EnumValueSequence {
    kind: super::AggregateKind,
    next_enum: BigInt,
    next_flag: BigInt,
    predecessor: EnumPredecessor,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EnumPredecessor {
    None,
    Completed,
    Pending,
    Failed,
}

impl EnumValueSequence {
    pub fn new(kind: super::AggregateKind) -> Self {
        Self {
            kind,
            next_enum: BigInt::zero(),
            next_flag: BigInt::one(),
            predecessor: EnumPredecessor::None,
        }
    }

    pub fn observe_integer(&mut self, value: &BigInt) {
        if self.kind == super::AggregateKind::Enum {
            self.next_enum = value + BigInt::one();
        } else {
            // Continue above zero and non-powers at the next strictly
            // greater power of two.
            self.next_flag = if value <= &BigInt::zero() {
                BigInt::one()
            } else {
                BigInt::one() << value.bits()
            };
        }
        self.predecessor = EnumPredecessor::Completed;
    }

    pub fn observe_pending(&mut self) {
        self.predecessor = EnumPredecessor::Pending;
    }

    pub fn observe_failed(&mut self) {
        self.predecessor = EnumPredecessor::Failed;
    }

    /// Advance the same plain/flags progression for a caller that owns constant
    /// admission separately. A waiting predecessor produces no value. A diagnosed failure propagates Error.
    pub fn implicit_value(&mut self) -> Option<ConstantValue> {
        match self.predecessor {
            EnumPredecessor::Failed => Some(ConstantValue::Error),
            EnumPredecessor::Pending => None,
            EnumPredecessor::None | EnumPredecessor::Completed => {
                let value = if self.kind == super::AggregateKind::Enum {
                    let value = self.next_enum.clone();
                    self.next_enum += BigInt::one();
                    ConstantValue::Integer(value)
                } else {
                    let value = self.next_flag.clone();
                    self.next_flag <<= 1;
                    ConstantValue::Integer(value)
                };
                self.predecessor = EnumPredecessor::Completed;
                Some(value)
            },
        }
    }
}
