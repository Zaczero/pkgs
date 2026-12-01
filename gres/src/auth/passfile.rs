//! Select the first matching password from a freshly opened PostgreSQL password file.
use std::io::{BufRead as _, BufReader};
use std::path::Path;

use zeroize::{Zeroize as _, Zeroizing};

use crate::failure::Failure;

/// Consume a matching field and its separator, honoring backslash quoting and a bare wildcard.
fn field<'a>(mut line: &'a [u8], expected: &[u8]) -> Option<&'a [u8]> {
    if let Some(tail) = line.strip_prefix(b"*:") {
        return Some(tail);
    }
    for &byte in expected {
        let (&first, rest) = line.split_first()?;
        if first == b':' {
            return None;
        }
        let (actual, rest) = if first == b'\\' {
            let (&quoted, rest) = rest.split_first()?;
            (quoted, rest)
        } else {
            (first, rest)
        };
        if actual != byte {
            return None;
        }
        line = rest;
    }
    line.strip_prefix(b":")
}

fn lookup(path: &Path, fields: [&[u8]; 4]) -> Result<Option<Zeroizing<Vec<u8>>>, Failure> {
    let (file, metadata) = match crate::provider::open_file(path) {
        Ok(opened) => opened,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(Failure::Input(
                "cannot open PostgreSQL password file as a regular file",
            ));
        },
    };
    #[cfg(not(unix))]
    drop(metadata);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(Failure::Input(
                "PostgreSQL password file permissions must exclude group and other access",
            ));
        }
    }
    let mut reader = BufReader::new(file);
    let mut line = Zeroizing::new(Vec::new());
    while reader
        .read_until(b'\n', &mut line)
        .map_err(|_| Failure::Input("cannot read PostgreSQL password file"))?
        != 0
    {
        let raw = line.strip_suffix(b"\n").unwrap_or(&line);
        let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
        if !raw.starts_with(b"#")
            && let Some(value) = fields.iter().try_fold(raw, |rest, key| field(rest, key))
        {
            let mut password = Zeroizing::new(Vec::with_capacity(value.len()));
            let mut iter = value.iter().copied();
            while let Some(b) = iter.next() {
                password.push(if b == b'\\' {
                    iter.next().unwrap_or(b)
                } else {
                    b
                });
            }
            return Ok(Some(password));
        }
        line.zeroize();
    }
    Ok(None)
}

/// Keep local filesystem latency off the protocol runtime. Match host identity, not the DNS answer.
pub(super) async fn password(
    credentials: &crate::provider::Credentials,
    path: &Path,
    host: &str,
    port: u16,
    db: &str,
    user: &str,
) -> Result<Option<Zeroizing<Vec<u8>>>, Failure> {
    let host = if cfg!(unix)
        && (host == "/tmp" || (cfg!(target_os = "linux") && host == "/var/run/postgresql"))
    {
        "localhost"
    } else {
        host
    };
    let (path, host, db, user) = (
        path.to_owned(),
        host.to_owned(),
        db.to_owned(),
        user.to_owned(),
    );
    credentials
        .blocking(move || {
            lookup(&path, [
                host.as_bytes(),
                port.to_string().as_bytes(),
                db.as_bytes(),
                user.as_bytes(),
            ])
        })
        .await
}
