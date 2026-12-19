use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinePosition {
    pub line: u32,
    pub column: u32,
}

/// Byte-offset line mapping. Columns are byte columns deliberately: all compiler spans are byte
/// ranges, and converting to display columns belongs to the diagnostic renderer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LineIndex {
    starts: Vec<u32>,
}

impl LineIndex {
    pub fn new(source: &[u8]) -> Self {
        let mut starts = vec![0];
        for index in memchr::memchr_iter(b'\n', source) {
            starts.push((index + 1) as u32);
        }
        Self { starts }
    }

    /// Map offsets in a wrapped source buffer to user coordinates. The first
    /// line starts after the generated prefix, which contains no newlines.
    pub fn after_prefix(source: &[u8], prefix_len: u32) -> Self {
        let mut lines = Self::new(source);
        assert!(
            lines.starts.get(1).is_none_or(|next| *next > prefix_len)
                && prefix_len as usize <= source.len()
        );
        lines.starts[0] = prefix_len;
        lines
    }

    pub fn line_count(&self) -> u32 {
        self.starts.len() as u32
    }

    pub fn position(&self, offset: u32) -> LinePosition {
        let line = self
            .starts
            .partition_point(|start| *start <= offset)
            .saturating_sub(1);
        LinePosition {
            line: line as u32,
            column: offset.saturating_sub(self.starts[line]),
        }
    }

    pub fn line_start(&self, line: u32) -> Option<u32> {
        self.starts.get(line as usize).copied()
    }

    pub fn line_range(&self, source: &[u8], line: u32) -> Option<TextRange> {
        let start = self.line_start(line)? as usize;
        let mut end = self
            .line_start(line + 1)
            .map_or(source.len(), |offset| offset as usize);
        if end > start && source.get(end - 1) == Some(&b'\n') {
            end -= 1;
        }
        if end > start && source.get(end - 1) == Some(&b'\r') {
            end -= 1;
        }
        Some(TextRange::new(start, end))
    }
}
