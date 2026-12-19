//! LLD response-file tokenizers and the host process's command-line budget.

#[cfg(windows)]
use std::ffi::OsStr;
use std::ffi::OsString;
use std::io;
use std::path::Path;

#[cfg(not(windows))]
pub(crate) const RESPONSE_FILE_THRESHOLD: usize = 128 * 1024;
// CreateProcessW allows at most 32,767 UTF-16 code units, including NUL.
#[cfg(windows)]
pub(crate) const RESPONSE_FILE_THRESHOLD: usize = 30_000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseFileSyntax {
    /// GNU- and wasm-flavor LLD select a tokenizer according to the host OS.
    HostDefault,
    /// Mach-O LLD uses GNU quoting on every host.
    Gnu,
    /// COFF LLD (link flavor) uses Windows quoting on every host.
    Coff,
}

impl ResponseFileSyntax {
    pub(super) fn render(self, arguments: &[OsString]) -> io::Result<Vec<u8>> {
        let windows = self == Self::Coff || (self == Self::HostDefault && cfg!(windows));
        let mut contents = Vec::new();
        for argument in arguments {
            #[cfg(unix)]
            let bytes = {
                use std::os::unix::ffi::OsStrExt;
                argument.as_bytes()
            };
            // LLVM Windows tools consume UTF-8 bytes internally (including
            // when reading UTF-16 response files); reject unpaired surrogates
            // instead of silently changing the selected path.
            #[cfg(windows)]
            let bytes = argument
                .to_str()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "LLD response arguments must be Unicode on Windows",
                    )
                })?
                .as_bytes();
            if bytes.contains(&0) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "NUL in LLD response argument",
                ));
            }
            contents.push(b'"');
            if windows {
                windows_quoted(bytes.iter().copied(), b'\\', b'"', |byte, count| {
                    contents.extend(std::iter::repeat_n(byte, count));
                });
            } else {
                for &byte in bytes {
                    if matches!(byte, b'\\' | b'"') {
                        contents.push(b'\\');
                    }
                    contents.push(byte);
                }
            }
            contents.extend_from_slice(b"\"\n");
        }
        Ok(contents)
    }
}

// Inside a Windows-quoted argument, ordinary backslashes are literal; only
// runs before a quote (including the closing quote) get doubled.
fn windows_quoted<T: Copy + Eq>(
    units: impl IntoIterator<Item = T>,
    slash: T,
    quote: T,
    mut repeat: impl FnMut(T, usize),
) {
    let mut slashes = 0;
    for unit in units {
        if unit == slash {
            slashes += 1;
            continue;
        }
        if unit == quote {
            repeat(slash, 2 * slashes + 1);
        } else {
            repeat(slash, slashes);
        }
        repeat(unit, 1);
        slashes = 0;
    }
    repeat(slash, 2 * slashes);
}

#[cfg(unix)]
pub(super) fn exceeds_command_budget(
    _tool: &Path,
    _flavor: Option<&str>,
    arguments: &[OsString],
) -> bool {
    use std::os::unix::ffi::OsStrExt;
    arguments
        .iter()
        .map(|arg| arg.as_bytes().len() + 1)
        .sum::<usize>()
        > RESPONSE_FILE_THRESHOLD
}

#[cfg(windows)]
pub(super) fn exceeds_command_budget(
    tool: &Path,
    flavor: Option<&str>,
    arguments: &[OsString],
) -> bool {
    use std::os::windows::ffi::OsStrExt;
    // Upper-bound Rust's command rendering by quoting every argument, including
    // the executable. Count actual UTF-16 code units, delimiters and NUL.
    let mut units = 1;
    for argument in std::iter::once(tool.as_os_str())
        .chain(
            flavor
                .into_iter()
                .flat_map(|flavor| [OsStr::new("-flavor"), OsStr::new(flavor)]),
        )
        .chain(arguments.iter().map(OsString::as_os_str))
    {
        units += 3;
        windows_quoted(
            argument.encode_wide(),
            u16::from(b'\\'),
            u16::from(b'"'),
            |_, count| units += count,
        );
        if units > RESPONSE_FILE_THRESHOLD {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coff_response_uses_windows_quoting_even_on_unix() {
        let arguments = ["C:\\work dir\\\u{65B0}\\", "a\\\"b", "", "x\\y"].map(OsString::from);
        let contents = ResponseFileSyntax::Coff.render(&arguments).unwrap();
        assert_eq!(
            contents,
            concat!(
                "\"C:\\work dir\\\u{65B0}\\\\\"\n",
                "\"a\\\\\\\"b\"\n",
                "\"\"\n",
                "\"x\\y\"\n"
            )
            .as_bytes()
        );
        assert_eq!(
            ResponseFileSyntax::Gnu.render(&arguments[3..]).unwrap(),
            b"\"x\\\\y\"\n"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_command_budget_counts_utf16_and_quote_overhead() {
        let executable = Path::new(r"C:\Program Files\LLVM\bin\ld.lld.exe");
        let within_budget = [OsString::from("\u{65B0}".repeat(20_000))];
        let beyond_budget = [OsString::from("\u{1f680}".repeat(16_000))];
        let quoted_beyond_budget = [OsString::from(r#"\""#.repeat(8_000))];
        assert!(!exceeds_command_budget(executable, None, &within_budget));
        assert!(exceeds_command_budget(
            executable,
            Some("gnu"),
            &beyond_budget
        ));
        assert!(exceeds_command_budget(
            executable,
            Some("gnu"),
            &quoted_beyond_budget
        ));
    }
}
