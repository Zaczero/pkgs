//! Render source-backed diagnostics, including generated origins and multiline excerpts.
use std::fmt::Write;
use std::io;

use anstyle::{AnsiColor, Style};
use unicode_width::UnicodeWidthStr;

use super::{DiagnosticCascadeGroup, DiagnosticReportRecord};
use crate::{
    Diagnostic, DiagnosticReport, DiagnosticSourceArena, LineIndex, Severity, TextRange,
    escape_terminal_controls, path_display,
};

struct RenderedLine {
    text: String,
    source_boundaries: Vec<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct DiagnosticWorkspace {
    pub number: u32,
    pub name: String,
}

/// How rendered diagnostics are laid out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DiagnosticStyle {
    /// Jai's `path:line,col: Error: message` headline followed by the
    /// annotated source lines; editor problem matchers key on the headline.
    #[default]
    Jai,
    /// One `path(line,col): error CODE: message` line per record.
    Msvc,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RenderOptions {
    pub style: DiagnosticStyle,
    pub color: bool,
}

/// Renders diagnostics against the source snapshots that own their spans.
/// Rendering is kept outside `Diagnostic` so diagnostics remain cheap,
/// serializable semantic data.
pub struct DiagnosticRenderer<'a> {
    sources: &'a [crate::DiagnosticSource],
    options: RenderOptions,
    cwd: Option<&'a std::path::Path>,
}

impl<'a> DiagnosticRenderer<'a> {
    pub fn new(sources: &'a DiagnosticSourceArena) -> Self {
        Self::with_options(sources, RenderOptions::default())
    }

    pub fn with_options(sources: &'a DiagnosticSourceArena, options: RenderOptions) -> Self {
        Self {
            sources: sources.as_slice(),
            options,
            cwd: None,
        }
    }

    #[cfg(test)]
    pub(super) fn with_cwd(mut self, cwd: Option<&'a std::path::Path>) -> Self {
        self.cwd = cwd;
        self
    }

    fn display_path(&self, key: &str) -> String {
        if let Some(cwd) = self.cwd
            && let Ok(relative) = crate::path_from_string(key).strip_prefix(cwd)
        {
            return path_display(&crate::path_to_string(relative));
        }
        path_display(key)
    }

    /// One cascade group: the primary record, then each related record and
    /// cause as supporting information.
    pub fn render_group(&self, group: &DiagnosticCascadeGroup) -> String {
        let mut output = self.render(&group.primary);
        for record in group.related.iter().chain(&group.causes) {
            output.push_str(match self.options.style {
                DiagnosticStyle::Jai => "\n\n",
                DiagnosticStyle::Msvc => "\n",
            });
            // MSVC prints one line per record. Keep a locationless fix
            // clickable at the primary without inventing a source in JSON.
            let anchor = if self.options.style == DiagnosticStyle::Msvc
                && record.diagnostic.is_help
                && record.source.is_none()
            {
                &group.primary
            } else {
                record
            };
            output.push_str(&self.render_as(&record.diagnostic, anchor, Severity::Note));
        }
        output
    }

    /// Render ordered groups with their workspace identities. A workspace
    /// header is emitted when the displayed workspace changes.
    pub fn render_groups<'workspace, 'group>(
        &self,
        groups: impl IntoIterator<
            Item = (
                Option<&'workspace DiagnosticWorkspace>,
                &'group DiagnosticCascadeGroup,
            ),
        >,
    ) -> Vec<String> {
        let mut previous = None;
        groups
            .into_iter()
            .map(|(workspace, group)| {
                let mut output = String::new();
                if previous.as_ref() != Some(&workspace)
                    && let Some(workspace) = workspace
                {
                    writeln!(
                        output,
                        "In Workspace {} (\"{}\"):",
                        workspace.number,
                        crate::escape_terminal_controls(&workspace.name)
                    )
                    .expect("writing to a String cannot fail");
                }
                previous = Some(workspace);
                output.push_str(&self.render_group(group));
                output
            })
            .collect()
    }

    pub fn render(&self, record: &DiagnosticReportRecord) -> String {
        self.render_as(&record.diagnostic, record, record.diagnostic.severity)
    }

    /// `record` presented at `severity`, which a group's supporting records
    /// override with `Note` whatever their own severity.
    fn render_as(
        &self,
        diagnostic: &Diagnostic,
        record: &DiagnosticReportRecord,
        severity: Severity,
    ) -> String {
        let file = record
            .source
            .and_then(|source| self.sources.get(source.0 as usize));
        let span = file.and_then(|file| {
            let range = record.diagnostic.range();
            (range.start <= range.end && range.end as usize <= file.bytes.len()).then_some(range)
        });
        let located = span.filter(|range| {
            record.diagnostic.point_at_start || !range.is_empty() || range.start != 0
        });
        let mut output = String::new();
        let location = match (file, located) {
            (Some(file), Some(range)) => Some((
                self.display_path(&file.path),
                Some(display_position(file, range.start)),
            )),
            (Some(file), None) => Some((self.display_path(&file.path), None)),
            (None, _) => None,
        };
        let code = diagnostic
            .code
            .filter(|code| crate::DiagnosticCode::from_str(code.0).is_some())
            .map(|code| code.0);
        let message = match (file, span) {
            (Some(_), None) => format!(
                "{} (invalid source span bytes {}..{})",
                diagnostic.public_message(),
                diagnostic.range().start,
                diagnostic.range().end
            ),
            _ => diagnostic.public_message().into_owned(),
        };
        let message = match self.options.style {
            DiagnosticStyle::Jai => crate::escape_terminal_controls_preserving_lines(&message),
            DiagnosticStyle::Msvc => escape_terminal_controls(&message),
        };
        self.headline(
            &mut output,
            location.as_ref(),
            severity,
            code,
            &message,
            diagnostic.is_help,
        );
        if record.source.is_some() && file.is_none() {
            output.insert_str(0, "<unknown source>: ");
        }
        if self.options.style == DiagnosticStyle::Msvc {
            return output;
        }
        if let (Some(file), Some(range)) = (file, located) {
            self.snippet(&mut output, file, range, severity);
        }
        if let Some(file) = file {
            self.origin_chain(&mut output, file);
        }
        output
    }

    fn headline(
        &self,
        output: &mut String,
        location: Option<&(String, Option<(u32, u32)>)>,
        severity: Severity,
        code: Option<&str>,
        message: &str,
        is_help: bool,
    ) {
        let bold = anstyle::Style::new().bold();
        let level = match severity {
            Severity::Error => anstyle::AnsiColor::BrightRed,
            Severity::Warning => anstyle::AnsiColor::BrightYellow,
            Severity::Info => anstyle::AnsiColor::BrightBlue,
            Severity::Note => anstyle::AnsiColor::BrightCyan,
        }
        .on_default()
        .bold();
        let (bold, level) = if self.options.color {
            (bold, level)
        } else {
            (anstyle::Style::new(), anstyle::Style::new())
        };
        match self.options.style {
            DiagnosticStyle::Jai => {
                if let Some((path, position)) = location {
                    (match position {
                        Some((line, column)) => {
                            write!(output, "{bold}{path}:{line},{column}:{bold:#} ")
                        },
                        None => write!(output, "{bold}{path}:{bold:#} "),
                    })
                    .expect("writing to a String cannot fail");
                }
                let name = match severity {
                    Severity::Error => "Error",
                    Severity::Warning => "Warning",
                    Severity::Info => "Info",
                    Severity::Note => "Info",
                };
                write!(output, "{level}{name}:{level:#} {bold}{message}{bold:#}")
                    .expect("writing to a String cannot fail");
            },
            DiagnosticStyle::Msvc => {
                if let Some((path, position)) = location {
                    (match position {
                        Some((line, column)) => write!(output, "{path}({line},{column}): "),
                        None => write!(output, "{path}: "),
                    })
                    .expect("writing to a String cannot fail");
                } else {
                    output.push_str("jai: ");
                }
                write!(
                    output,
                    "{}",
                    if is_help {
                        "help"
                    } else {
                        severity_name(severity)
                    }
                )
                .expect("writing to a String cannot fail");
                if let Some(code) = code {
                    write!(output, " {code}").expect("writing to a String cannot fail");
                }
                write!(output, ": {message}").expect("writing to a String cannot fail");
            },
        }
    }

    /// Render at most two preceding context lines and the span's first line.
    fn snippet(
        &self,
        output: &mut String,
        file: &crate::DiagnosticSource,
        range: TextRange,
        severity: Severity,
    ) {
        let first = file.lines.position(range.start).line;
        let Some(error_range) = file.lines.line_range(&file.bytes, first) else {
            return;
        };
        let mut first_context = first.saturating_sub(2);
        let mut candidate = first_context;
        while candidate < first {
            let Some(context_range) = file.lines.line_range(&file.bytes, candidate) else {
                return;
            };
            let context = render_source_line(
                &file.bytes[context_range.start as usize..context_range.end as usize],
                &[],
            )
            .text;
            if !context.chars().all(char::is_whitespace) {
                candidate += 1;
                continue;
            }
            first_context = candidate + 1;
            break;
        }

        let raw_span_start = range
            .start
            .clamp(error_range.start, error_range.end)
            .saturating_sub(error_range.start) as usize;
        let raw_span_end = range
            .end
            .clamp(range.start, error_range.end)
            .saturating_sub(error_range.start) as usize;
        let mut lines = Vec::new();
        for line in first_context..=first {
            let Some(line_range) = file.lines.line_range(&file.bytes, line) else {
                return;
            };
            let source = &file.bytes[line_range.start as usize..line_range.end as usize];
            let boundaries = if line == first {
                [raw_span_start, raw_span_end].to_vec()
            } else {
                Vec::new()
            };
            lines.push(render_source_line(source, &boundaries));
        }
        let common_indent = lines
            .iter()
            .map(|line| {
                line.text
                    .chars()
                    .take_while(|character| character.is_whitespace())
                    .count()
            })
            .min()
            .unwrap_or(0);
        let mut dedented_lines = Vec::with_capacity(lines.len());
        let mut dedent_bytes = Vec::with_capacity(lines.len());
        for line in &lines {
            let prefix_bytes = byte_at_character_column(&line.text, common_indent);
            dedent_bytes.push(prefix_bytes);
            dedented_lines.push(line.text[prefix_bytes..].to_owned());
        }

        let error_line = dedented_lines
            .last()
            .expect("the span's first line is included");
        let error_dedent = *dedent_bytes
            .last()
            .expect("the span's first line is included");
        let rendered_error = lines.last().expect("the span's first line is included");
        let start_byte = rendered_error.source_boundaries[0]
            .saturating_sub(error_dedent)
            .min(error_line.len());
        let end_byte = rendered_error.source_boundaries[1]
            .saturating_sub(error_dedent)
            .clamp(start_byte, error_line.len());
        let highlight_byte_end = if start_byte == end_byte {
            error_line[start_byte..]
                .chars()
                .next()
                .map_or(end_byte, |character| start_byte + character.len_utf8())
        } else {
            end_byte
        };
        let line_width = UnicodeWidthStr::width(error_line.as_str());
        let highlight_start = UnicodeWidthStr::width(&error_line[..start_byte]).min(line_width);
        let highlight_end = UnicodeWidthStr::width(&error_line[..end_byte])
            .max(highlight_start.saturating_add(1))
            .min(line_width);

        output.push_str("\n\n");
        for (index, line) in dedented_lines.iter().enumerate() {
            if index > 0 {
                output.push('\n');
            }
            if index + 1 == dedented_lines.len() {
                self.push_highlighted_line(output, line, start_byte, highlight_byte_end, severity);
            } else {
                output.push_str("    ");
                output.push_str(line);
            }
        }
        if !self.options.color {
            let caret_width = highlight_end.saturating_sub(highlight_start);
            output.push('\n');
            write!(
                output,
                "    {}{}",
                " ".repeat(highlight_start),
                "^".repeat(caret_width.max(1))
            )
            .expect("writing to a String cannot fail");
        }
    }

    fn push_highlighted_line(
        &self,
        output: &mut String,
        line: &str,
        start: usize,
        end: usize,
        severity: Severity,
    ) {
        output.push_str("    ");
        if !self.options.color || start == end {
            output.push_str(line);
            return;
        }
        let style = severity_style(severity);
        output.push_str(&line[..start]);
        write!(output, "{style}{}{style:#}", &line[start..end])
            .expect("writing to a String cannot fail");
        output.push_str(&line[end..]);
    }

    /// Generated sources name the site that produced them, recursively.
    fn origin_chain(&self, output: &mut String, file: &crate::DiagnosticSource) {
        let mut source = file;
        let mut visited = std::collections::BTreeSet::new();
        while let Some(origin) = &source.origin {
            if !visited.insert(source.source) {
                break;
            }
            let Some(parent) = self.sources.get(origin.parent.0 as usize) else {
                break;
            };
            if origin.call_site.start > origin.call_site.end
                || origin.call_site.end as usize > parent.bytes.len()
            {
                output.push_str("\n\n");
                write!(
                    output,
                    "Info: ... which was generated by {} at invalid call-site bytes {}..{}.",
                    origin.label, origin.call_site.start, origin.call_site.end
                )
                .expect("writing to a String cannot fail");
                break;
            }
            output.push_str("\n\n");
            self.headline(
                output,
                Some(&(
                    self.display_path(&parent.path),
                    Some(display_position(parent, origin.call_site.start)),
                )),
                Severity::Note,
                None,
                &format!("... which was generated by {} here.", origin.label),
                false,
            );
            if self.options.style == DiagnosticStyle::Jai {
                self.snippet(output, parent, origin.call_site, Severity::Note);
            }
            source = parent;
        }
        if source.origin.is_none()
            && let Some(origin) = &source.source_origin
        {
            write!(
                output,
                "\n\nInfo: ... which was generated by {} in an unloaded file (bytes {}..{}).",
                crate::escape_terminal_controls(&origin.label),
                origin.call_site.start,
                origin.call_site.end
            )
            .expect("writing to a String cannot fail");
        }
    }
}

fn severity_style(severity: Severity) -> anstyle::Style {
    match severity {
        Severity::Error => anstyle::AnsiColor::BrightRed,
        Severity::Warning => anstyle::AnsiColor::BrightYellow,
        Severity::Info => anstyle::AnsiColor::BrightBlue,
        Severity::Note => anstyle::AnsiColor::BrightCyan,
    }
    .on_default()
    .bold()
}

/// Sanitize a source line for display and locate a byte range in terminal cells.
/// The range is relative to the line and must be within its byte length.
pub fn render_highlighted_line(
    source: &[u8],
    range: std::ops::Range<usize>,
) -> (String, usize, usize) {
    let rendered = render_source_line(source, &[range.start, range.end]);
    let start = rendered.source_boundaries[0];
    let end = rendered.source_boundaries[1];
    let prefix = rendered.text[..start].width();
    let width = rendered.text[..end].width().saturating_sub(prefix).max(1);
    (rendered.text, prefix, width)
}

/// Leave space for a gutter in an 80-column terminal. Choose cut points
/// before escaping, so an escaped control cannot straddle the window edge.
fn excerpt_line(source: &[u8], range: std::ops::Range<usize>) -> (String, usize, usize) {
    use unicode_width::UnicodeWidthChar;
    const CELLS: usize = 68;
    if source.len() <= CELLS {
        let full = render_highlighted_line(source, range.clone());
        if full.0.width() <= CELLS {
            return full;
        }
    }
    // Keep at most a window on either side of the mark. A generated line
    // can be megabytes long; do not allocate a row of cells for every byte.
    let mut breaks = std::collections::VecDeque::from([(0, 0)]);
    let mut offset = 0;
    let mut cells = 0;
    let mut joined = false;
    'line: for chunk in source.utf8_chunks() {
        let valid = chunk.valid();
        let invalid = (!chunk.invalid().is_empty()).then_some((valid.len(), '\u{fffd}'));
        for (index, ch) in valid.char_indices().chain(invalid) {
            let width = match ch {
                '\t' => 4,
                c if c.is_control() => crate::escape_terminal_controls(&c.to_string()).len(),
                c => c.width().unwrap_or(0),
            };
            if width > 0 && !joined {
                let byte = offset + index;
                if byte <= range.start {
                    while breaks.front().is_some_and(|&(_, x)| x + CELLS < cells) {
                        breaks.pop_front();
                    }
                } else if breaks.len() > CELLS * 2 {
                    break 'line;
                }
                breaks.push_back((byte, cells));
            }
            cells += width;
            joined = ch == '\u{200d}';
        }
        offset += valid.len() + chunk.invalid().len();
    }
    if cells <= CELLS {
        return render_highlighted_line(source, range);
    }
    breaks.push_back((source.len(), cells));
    let mark = breaks[breaks.partition_point(|&(byte, _)| byte <= range.start) - 1].1;
    let left = mark
        .saturating_sub(CELLS / 3)
        .min(cells.saturating_sub(CELLS - 2));
    let (begin, first) = breaks[breaks.partition_point(|&(_, x)| x < left)];
    let end = breaks[breaks.partition_point(|&(_, x)| x <= first + CELLS - 2) - 1].0;
    let window = range.start.clamp(begin, end) - begin..range.end.clamp(begin, end) - begin;
    let (mut text, mut prefix, width) = render_highlighted_line(&source[begin..end], window);
    if begin != 0 {
        text.insert(0, '…');
        prefix += 1;
    }
    if end != source.len() {
        text.push('…');
    }
    (text, prefix, width)
}

fn render_source_line(source: &[u8], boundaries: &[usize]) -> RenderedLine {
    let mut text = String::with_capacity(source.len());
    let mut source_boundaries = vec![None; boundaries.len()];
    for (index, boundary) in boundaries.iter().enumerate() {
        if *boundary == 0 {
            source_boundaries[index] = Some(0);
        }
    }

    let mut cursor = 0;
    for chunk in source.utf8_chunks() {
        let valid = chunk.valid();
        append_valid_source(valid, cursor, &mut text, boundaries, &mut source_boundaries);
        cursor += valid.len();
        if !chunk.invalid().is_empty() {
            let end = cursor + chunk.invalid().len();
            let before = text.len();
            text.push('\u{fffd}');
            map_source_boundaries(
                cursor,
                end,
                before,
                text.len(),
                boundaries,
                &mut source_boundaries,
            );
            cursor = end;
        }
    }
    for (index, boundary) in boundaries.iter().enumerate() {
        if source_boundaries[index].is_none() && *boundary == source.len() {
            source_boundaries[index] = Some(text.len());
        }
    }
    debug_assert!(source_boundaries.iter().all(Option::is_some));
    RenderedLine {
        text,
        source_boundaries: source_boundaries
            .into_iter()
            .map(|boundary| boundary.unwrap_or(0))
            .collect(),
    }
}

fn append_valid_source(
    source: &str,
    source_offset: usize,
    output: &mut String,
    boundaries: &[usize],
    rendered_boundaries: &mut [Option<usize>],
) {
    for (offset, character) in source.char_indices() {
        let start = source_offset + offset;
        let end = start + character.len_utf8();
        let before = output.len();
        if character == '\t' {
            output.push_str("    ");
        } else if character.is_control() {
            let mut buffer = [0; 4];
            output.push_str(&crate::escape_terminal_controls(
                character.encode_utf8(&mut buffer),
            ));
        } else {
            output.push(character);
        }
        map_source_boundaries(
            start,
            end,
            before,
            output.len(),
            boundaries,
            rendered_boundaries,
        );
    }
}

fn map_source_boundaries(
    start: usize,
    end: usize,
    before: usize,
    after: usize,
    boundaries: &[usize],
    rendered_boundaries: &mut [Option<usize>],
) {
    for (index, boundary) in boundaries.iter().enumerate() {
        if *boundary == start || (start < *boundary && *boundary < end) {
            rendered_boundaries[index] = Some(before);
        } else if *boundary == end {
            rendered_boundaries[index] = Some(after);
        }
    }
}

fn byte_at_character_column(text: &str, column: usize) -> usize {
    text.char_indices()
        .nth(column)
        .map_or(text.len(), |(offset, _)| offset)
}

/// One-based line and character column of a byte offset, as editors count.
fn display_position(file: &crate::DiagnosticSource, offset: u32) -> (u32, u32) {
    let position = file.lines.position(offset);
    let line_start = (offset - position.column) as usize;
    let prefix = &file.bytes[line_start..offset as usize];
    let column = String::from_utf8_lossy(prefix).chars().count() as u32;
    (position.line + 1, column + 1)
}

fn severity_name(severity: Severity) -> &'static str {
    match severity {
        Severity::Error => "error",
        Severity::Warning => "warning",
        Severity::Info => "info",
        Severity::Note => "note",
    }
}

impl DiagnosticCascadeGroup {
    /// The checker already describes inline expansion and splice sites. Add only
    /// generation sites not yet shown, including ancestors of related records.
    pub fn add_origins(&mut self, sources: &DiagnosticSourceArena) {
        let mut shown = crate::HashSet::default();
        let mut visited = crate::HashSet::default();
        let mut added = Vec::new();
        for record in self.records() {
            if let Some(id) = record.source {
                shown.insert((id, record.diagnostic.range()));
            }
        }
        for record in self.records() {
            let mut next = record.source;
            while let Some(id) = next
                && visited.insert(id)
                && let Some(origin) = sources.get(id).and_then(|s| s.origin.as_ref())
            {
                next = Some(origin.parent);
                if shown.insert((origin.parent, origin.call_site)) {
                    let parent = sources.get(origin.parent).expect("bound origin parent");
                    added.push(DiagnosticReportRecord {
                        diagnostic: Diagnostic::in_file(
                            parent.file,
                            Severity::Note,
                            origin.call_site,
                            format!("generated by {} here", origin.label),
                        ),
                        source: next,
                    });
                }
            }
        }
        self.related.extend(added);
    }
}

/// Terminal rendering reads only resolved source references. A CLI may map
/// generated spans back to the original operand without changing semantic
/// snapshots or feeding presentation coordinates back into report merging.
pub struct DiagnosticView<'a> {
    pub sources: &'a [crate::DiagnosticSource],
    pub groups: &'a [DiagnosticCascadeGroup],
}

impl DiagnosticReport {
    pub fn view(&self) -> DiagnosticView<'_> {
        DiagnosticView {
            sources: self.sources.as_slice(),
            groups: self.groups(),
        }
    }

    /// Transfer the source table and ordered groups for presentation. Keep
    /// their positions: references and workspace annotations are positional.
    pub fn into_render_parts(self) -> (Vec<crate::DiagnosticSource>, Vec<DiagnosticCascadeGroup>) {
        (self.sources.into_sources(), self.groups)
    }

    /// Render one report with Jai headlines and source annotations.
    pub fn write_annotated<W: io::Write>(
        &self,
        out: &mut W,
        color: bool,
        workspaces: &[Option<DiagnosticWorkspace>],
    ) -> io::Result<()> {
        self.view().write_human(
            out,
            RenderOptions {
                color,
                ..Default::default()
            },
            workspaces,
            None,
        )
    }
}

impl DiagnosticView<'_> {
    pub fn source(&self, id: crate::DiagnosticSourceRef) -> Option<&crate::DiagnosticSource> {
        self.sources.get(id.0 as usize)
    }

    /// Display paths relative to `cwd` if given, otherwise use their stored
    /// spelling. For CLI diagnostics, `cwd` is the invocation directory, not
    /// the directory chosen by a running metaprogram.
    pub fn write_human<W: io::Write>(
        &self,
        out: &mut W,
        options: RenderOptions,
        workspaces: &[Option<DiagnosticWorkspace>],
        cwd: Option<&std::path::Path>,
    ) -> io::Result<()> {
        let style = |s| if options.color { s } else { Style::new() };
        let bold = style(Style::new().bold());
        let gutter = style(AnsiColor::Blue.on_default().dimmed());
        let mut previous = None;
        let renderer = DiagnosticRenderer {
            sources: self.sources,
            options,
            cwd,
        };
        for (number, group) in self.groups.iter().enumerate() {
            if number != 0 && options.style == DiagnosticStyle::Jai {
                writeln!(out)?;
            }
            let workspace = workspaces.get(number).and_then(Option::as_ref);
            if workspace != previous
                && let Some(workspace) = workspace
            {
                writeln!(
                    out,
                    "In workspace {} (\"{}\"):",
                    workspace.number,
                    escape_terminal_controls(&workspace.name)
                )?;
            }
            previous = workspace;
            if options.style == DiagnosticStyle::Msvc {
                writeln!(out, "{}", renderer.render_group(group))?;
                continue;
            }
            let width = group
                .records()
                .filter_map(|record| {
                    let file = self.source(record.source?)?;
                    let end = record.diagnostic.range().end.saturating_sub(1);
                    Some((file.lines.position(end).line + 1).to_string().len())
                })
                .max()
                .unwrap_or(1);
            for (index, record) in group.records().enumerate() {
                let diag = &record.diagnostic;
                let (kind, color) = if diag.is_help {
                    ("Help", AnsiColor::Green)
                } else if index != 0 {
                    ("Note", AnsiColor::Cyan)
                } else {
                    match diag.severity {
                        Severity::Error => ("Error", AnsiColor::Red),
                        Severity::Warning => ("Warning", AnsiColor::Yellow),
                        Severity::Note => ("Note", AnsiColor::Cyan),
                        Severity::Info => ("Info", AnsiColor::Cyan),
                    }
                };
                let level = style(color.on_default().bold());
                let mut excerpt = None;
                if let Some(file) = record.source.and_then(|id| self.source(id)) {
                    let path = renderer.display_path(&file.path);
                    let range = diag.range();
                    // A zero sentinel denotes the file as a whole; a span
                    // starting at zero with nonzero length is still located.
                    if (!diag.point_at_start && range == TextRange::new(0, 0))
                        || range.start > range.end
                        || range.end as usize > file.bytes.len()
                    {
                        write!(out, "{bold}{path}:{bold:#} ")?;
                    } else {
                        let (line, column) = display_position(file, range.start);
                        write!(out, "{bold}{path}:{line},{column}:{bold:#} ")?;
                        excerpt = Some(Excerpt::new(&file.lines, &file.bytes, range));
                    }
                } else if index == 0 {
                    write!(out, "jai: ")?;
                } else {
                    write!(out, "{:width$} {gutter}={gutter:#} ", "")?;
                }
                let message =
                    crate::escape_terminal_controls_preserving_lines(&diag.public_message());
                let mut lines = message.split_terminator('\n');
                let emphasis = if index == 0 { bold } else { Style::new() };
                writeln!(
                    out,
                    "{level}{kind}:{level:#} {emphasis}{}{emphasis:#}",
                    lines.next().unwrap_or_default()
                )?;
                for line in lines {
                    writeln!(out, "{:width$} {gutter}|{gutter:#} {line}", "")?;
                }
                if let Some(excerpt) = excerpt {
                    excerpt.write(out, diag.label.as_deref(), level, gutter, width)?;
                }
            }
        }
        Ok(())
    }
}

struct Excerpt<'a> {
    index: &'a LineIndex,
    bytes: &'a [u8],
    span: TextRange,
    first: u32,
    last: u32,
}

impl<'a> Excerpt<'a> {
    fn new(index: &'a LineIndex, bytes: &'a [u8], span: TextRange) -> Self {
        let start = span.start.min(bytes.len() as u32);
        let end = span.end.min(bytes.len() as u32).max(start);
        let pos = index.position(start);
        let last = index.position(end.saturating_sub(1).max(start)).line;
        Self {
            index,
            bytes,
            span: TextRange { start, end },
            first: pos.line,
            last,
        }
    }

    fn write(
        &self,
        out: &mut impl io::Write,
        label: Option<&str>,
        level: Style,
        gutter: Style,
        width: usize,
    ) -> io::Result<()> {
        let first = self
            .first
            .checked_sub(1)
            .filter(|line| {
                self.index
                    .line_range(self.bytes, *line)
                    .is_some_and(|range| {
                        self.bytes[range.start as usize..range.end as usize]
                            .iter()
                            .any(|byte| !byte.is_ascii_whitespace())
                    })
            })
            .unwrap_or(self.first);
        for line in (first..=(self.first + 1).min(self.last))
            .chain(self.last.saturating_sub(1).max(self.first + 2)..=self.last)
        {
            if line == self.last.saturating_sub(1) && line > self.first + 2 {
                writeln!(out, "{gutter}{:>width$} | …{gutter:#}", "")?;
            }
            let row = self
                .index
                .line_range(self.bytes, line)
                .expect("excerpt line came from index");
            let raw = &self.bytes[row.start as usize..row.end as usize];
            let start = (self.span.start.clamp(row.start, row.end) - row.start) as usize;
            let end = (self.span.end.clamp(row.start, row.end) - row.start) as usize;
            let (text, offset, count) = excerpt_line(raw, start..end);
            writeln!(out, "{gutter}{:>width$} |{gutter:#} {text}", line + 1)?;
            if line >= self.first {
                write!(
                    out,
                    "{:width$} {gutter}|{gutter:#} {:offset$}{level}{}{level:#}",
                    "",
                    "",
                    "^".repeat(count)
                )?;
                if line == self.last
                    && let Some(label) = label
                {
                    write!(out, " {}", escape_terminal_controls(label))?;
                }
                writeln!(out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use unicode_width::UnicodeWidthStr;

    use super::{excerpt_line, render_highlighted_line};

    #[test]
    fn long_lines_keep_the_mark_inside_the_window() {
        let prefix = "界a\u{301}\x1b".repeat(60);
        let text = format!("{prefix}missing{}", "z".repeat(100));
        let mark = prefix.len();
        let (visible, offset, width) = excerpt_line(text.as_bytes(), mark..mark + 7);
        assert_eq!(visible.split_once("missing").unwrap().0.width(), offset);
        assert_eq!(width, 7);
        assert!(visible.width() <= 68 && visible.starts_with('…') && visible.ends_with('…'));
        let (visible, offset, width) = excerpt_line(text.as_bytes(), mark..text.len());
        assert_eq!(visible.width(), offset + width + 1);
    }

    #[test]
    fn malformed_utf8_keeps_byte_boundaries_and_display_widths() {
        // Invalid prefixes before an ASCII byte and at EOF each occupy one cell.
        let line = b"\t\xe2\x82A\x1b\xe7\x95\x8c\xf0\x9f";
        let visible = "    �A\\u{1b}界�";
        for (range, prefix, width) in [(2..3, 4, 1), (3..4, 5, 1), (5..8, 12, 2), (9..10, 14, 1)] {
            let (text, offset, count) = render_highlighted_line(line, range);
            assert_eq!(text, visible);
            assert_eq!((offset, count), (prefix, width));
        }
    }
}
