//! Consuming publication into final scalar, array and grouped storage.
//!
//! Geometry selection and source-field evaluation precede this boundary.
//! Literal binding transfers the admitted storage and its frame together.

use super::receipt::{
    PendingAdmission, PendingPublicationRow, ProducerDrawingReceipt, ProducerImageId,
    ProducerLiteral, ProducerReceipt, PublicationCall, PublicationOutcome, PublicationRejection,
    StorageTarget,
};
use crate::error::Result;
use crate::geometry::embedding_completion::binding::bind_final_literals;
use crate::geometry::embedding_completion::literals::{FlatLiteralLayout, LiteralAddress};
use crate::geometry::embedding_completion::storage::{
    FinalGroupRows, LiteralCheck, LiteralStorage, SealedOutput,
};
use crate::geometry::embedding_search::account::EvaluationBudget;
use crate::geometry::space::Space;
use crate::geometry::storage::ArrayRows;
use crate::geometry::{GeometryErrorKind, Shape};
use crate::work::{Unmetered, Work};

pub(crate) struct FinishedGeometry {
    storage: LiteralStorage,
    frame: Space,
    scalar_layout: Option<Box<FlatLiteralLayout<ProducerImageId>>>,
    checked: Vec<ProducerLiteral>,
}

impl FinishedGeometry {
    pub(super) fn from_sealed(
        sealed: SealedOutput<ProducerImageId>,
        frame: Space,
        checked: Vec<ProducerLiteral>,
    ) -> Self {
        let (storage, scalar_layout) = sealed.into_publication_parts();
        Self {
            storage,
            frame,
            scalar_layout,
            checked,
        }
    }

    pub(super) const fn from_admitted_rows(rows: ArrayRows, frame: Space) -> Self {
        Self {
            storage: LiteralStorage::Rows(rows),
            frame,
            scalar_layout: None,
            checked: Vec::new(),
        }
    }

    pub(in crate::geometry) fn into_pending_row(
        mut self,
        logical_row: usize,
        work: EvaluationBudget,
        output_frame: &Space,
    ) -> Result<PendingPublicationRow> {
        if self.frame != *output_frame {
            return Err(GeometryErrorKind::Invalid(
                "checked result frame does not match its admitted array frame".into(),
            )
            .into());
        }
        let LiteralStorage::Scalar(shape) = self.storage else {
            return Err(GeometryErrorKind::Invalid(
                "only a checked scalar result can enter a row publication batch".into(),
            )
            .into());
        };
        let layout = self.scalar_layout.take().ok_or_else(|| {
            GeometryErrorKind::Invalid("checked result has no retained literal layout".into())
        })?;
        if layout.scalar_literal_count() == 0 {
            self.checked.clear();
        } else {
            self.checked.retain_mut(|literal| {
                let address = &mut literal.address;
                if address.operation != 0
                    || address.logical_row != 0
                    || address.group_row.is_some()
                    || address.value_row.is_some()
                {
                    return false;
                }
                address.logical_row = logical_row;
                true
            });
        }
        Ok(PendingPublicationRow {
            shape,
            logical_row,
            admission: PendingAdmission::Checked {
                layout,
                address: LiteralAddress {
                    operation: 0,
                    logical_row,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                records: self.checked,
                work,
                #[cfg(test)]
                producer_drawing: false,
            },
        })
    }

    pub(crate) fn into_scalar(self) -> Result<(Shape, Space)> {
        match self.storage {
            LiteralStorage::Scalar(shape) => Ok((shape, self.frame)),
            LiteralStorage::Rows(_) | LiteralStorage::Groups(_) => Err(GeometryErrorKind::Invalid(
                "non-scalar finished geometry cannot be adopted as a scalar".into(),
            )
            .into()),
        }
    }

    pub(crate) fn into_array(self) -> Result<(ArrayRows, Space)> {
        match self.storage {
            LiteralStorage::Rows(rows) => Ok((rows, self.frame)),
            LiteralStorage::Scalar(_) | LiteralStorage::Groups(_) => {
                Err(GeometryErrorKind::Invalid(
                    "finished geometry does not own admitted array rows".into(),
                )
                .into())
            },
        }
    }

    pub(crate) fn into_groups(self) -> Result<(FinalGroupRows, Space)> {
        match self.storage {
            LiteralStorage::Groups(groups) => Ok((groups, self.frame)),
            LiteralStorage::Scalar(_) | LiteralStorage::Rows(_) => Err(GeometryErrorKind::Invalid(
                "finished geometry does not own admitted Groups rows".into(),
            )
            .into()),
        }
    }
}

pub(in crate::geometry) fn finish_geographic<W: Work>(
    call: PublicationCall<'_, W>,
    target: StorageTarget,
) -> Result<PublicationOutcome> {
    let PublicationCall {
        receipt,
        frame,
        work,
    } = call;
    match receipt {
        ProducerReceipt::ArrayBatch(batch) => {
            if target != StorageTarget::Array {
                return Err(GeometryErrorKind::Invalid(
                    "ArrayRows receipt requires an Array storage target".into(),
                )
                .into());
            }
            super::storage::finish_array_batch(batch, frame, work)
        },
        ProducerReceipt::ProducerDrawing(ProducerDrawingReceipt { buffers, literals }) => {
            let mut receiver = super::binding::CheckedLiteralSnapshot::new(literals)?;
            let buffers = buffers.admit_target(target)?;
            match bind_final_literals(buffers, &mut receiver, work)? {
                LiteralCheck::Pass(sealed) => {
                    let checked = if target == StorageTarget::Scalar {
                        receiver.into_records()
                    } else {
                        Vec::new()
                    };
                    Ok(PublicationOutcome::Pass(FinishedGeometry::from_sealed(
                        sealed, frame, checked,
                    )))
                },
                LiteralCheck::Reject(images) => Ok(PublicationOutcome::Reject(
                    PublicationRejection::ProducerDrawing(images),
                )),
            }
        },
    }
}

pub(in crate::geometry) fn finish_producer_drawing(
    receipt: ProducerDrawingReceipt,
    frame: Space,
    target: StorageTarget,
) -> Result<FinishedGeometry> {
    let mut work = Unmetered;
    match finish_geographic(
        PublicationCall::new(ProducerReceipt::ProducerDrawing(receipt), frame, &mut work),
        target,
    )? {
        PublicationOutcome::Pass(finished) => Ok(finished),
        PublicationOutcome::Reject(PublicationRejection::ProducerDrawing(images)) => {
            Err(GeometryErrorKind::Invalid(
                format!(
                    "final producer storage changed {} checked output records",
                    images.len()
                )
                .into(),
            )
            .into())
        },
        PublicationOutcome::Reject(PublicationRejection::Batch(_)) => {
            Err(GeometryErrorKind::Invalid(
                "producer finisher returned a different rejection family".into(),
            )
            .into())
        },
    }
}
