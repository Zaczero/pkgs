//! Error locations and source extents for admitted Code captures.

use jai_base::TextRange;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CaptureError {
    #[error(transparent)]
    Projection(Box<crate::CodeProjectionError>),
    #[error("cannot retain the Code graph: {error}")]
    GraphClosure {
        #[source]
        error: Box<crate::CodeGraphImageError>,
        range: TextRange,
    },
}

impl CaptureError {
    pub fn source_range(&self) -> TextRange {
        match self {
            Self::GraphClosure { range, .. } => *range,
            Self::Projection(error) => error.source_range(),
        }
    }
}

impl From<crate::CodeProjectionError> for CaptureError {
    fn from(error: crate::CodeProjectionError) -> Self {
        Self::Projection(Box::new(error))
    }
}

pub(crate) fn code_item_range(source: &[u8], range: TextRange) -> TextRange {
    let start = range
        .start
        .checked_sub(1)
        .filter(|start| source[*start as usize].is_ascii_whitespace())
        .unwrap_or(range.start);
    TextRange::new(
        start as usize,
        without_terminal_semicolon(source, range).end as usize,
    )
}

fn without_terminal_semicolon(source: &[u8], range: TextRange) -> TextRange {
    let end = if range.end > range.start && source.get(range.end as usize - 1) == Some(&b';') {
        range.end - 1
    } else {
        range.end
    };
    TextRange::new(range.start as usize, end as usize)
}

#[cfg(test)]
mod tests;
