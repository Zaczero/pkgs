//! Retain a bounded group of server notices for the application's log.
use std::io;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::AsyncReadExt as _;

use super::Wire;
use crate::failure::Failure;

/// Notices retained between two reports; later ones are only counted.
const KEEP: usize = 32;
/// Bytes kept from one field. Longer text ends with an ellipsis.
const FIELD: usize = 8 * 1024;

/// One NoticeResponse: severity, SQLSTATE, message, detail and hint.
pub(crate) type Notice = (String, String, String, Option<String>, Option<String>);

#[derive(Default)]
pub(super) struct Notices {
    group: Mutex<(Vec<Notice>, u64)>,
    pending: AtomicBool,
}
impl Notices {
    pub(super) const fn new() -> Self {
        Self {
            group: Mutex::new((Vec::new(), 0)),
            pending: AtomicBool::new(false),
        }
    }
    /// Most operations have no diagnostics. Only a published group requires
    /// the caller to take the log lock or enter the Python reporter.
    pub(super) fn pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }
    fn record(&self, notice: Notice) {
        let mut group = self.group.lock().expect("notice group");
        if group.0.len() < KEEP {
            group.0.push(notice);
        } else {
            group.1 = group.1.saturating_add(1);
        }
        // Publish under the lock: a concurrent drain must clear the flag
        // together with the group, not just before we set it.
        self.pending.store(true, Ordering::Release);
        drop(group);
    }
    /// The retained notices in arrival order, and how many more arrived.
    pub(crate) fn take(&self) -> Option<(Vec<Notice>, u64)> {
        let mut group = self.group.lock().expect("notice group");
        if group.0.is_empty() {
            return None;
        }
        self.pending.store(false, Ordering::Release);
        Some(std::mem::take(&mut *group))
    }
}

#[derive(Default)]
struct Fields {
    severity: Vec<u8>,
    localized: Vec<u8>,
    sqlstate: Vec<u8>,
    message: Vec<u8>,
    detail: Option<Vec<u8>>,
    hint: Option<Vec<u8>>,
    truncated: [bool; 3],
}
impl Fields {
    /// Where the current field's bytes go, or None for fields that are not retained.
    fn slot(&mut self, code: u8) -> Option<(&mut Vec<u8>, Option<&mut bool>)> {
        let [message, detail, hint] = &mut self.truncated;
        match code {
            b'V' => Some((&mut self.severity, None)),
            b'S' => Some((&mut self.localized, None)),
            b'C' => Some((&mut self.sqlstate, None)),
            b'M' => Some((&mut self.message, Some(message))),
            b'D' => Some((self.detail.get_or_insert_default(), Some(detail))),
            b'H' => Some((self.hint.get_or_insert_default(), Some(hint))),
            _ => None,
        }
    }
    fn finish(self) -> Notice {
        let text = |bytes: Vec<u8>, cut: bool| {
            let mut s = String::from_utf8_lossy_owned(bytes);
            if cut {
                s.push('\u{2026}');
            }
            s
        };
        // `V` is the untranslated severity (PostgreSQL 9.6 and later); `S` may be localized.
        let severity = if self.severity.is_empty() {
            self.localized
        } else {
            self.severity
        };
        let [m, d, h] = self.truncated;
        (
            text(severity, false),
            text(self.sqlstate, false),
            text(self.message, m),
            self.detail.map(|v| text(v, d)),
            self.hint.map(|v| text(v, h)),
        )
    }
}

impl<S: tokio::io::AsyncRead + Unpin> Wire<S> {
    /// Read one NoticeResponse in bounded chunks, keeping at most `FIELD` bytes of each
    /// retained field. Drain the complete frame before publishing it.
    pub(crate) async fn notice(&mut self, mut left: u64) -> Result<(), Failure> {
        let mut buf = [0_u8; 1024];
        let mut fields = Fields::default();
        let mut field: Option<u8> = None;
        'body: while left != 0 {
            let n = (&mut self.socket).take(left).read(&mut buf).await?;
            if n == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            left = left.wrapping_sub(n as u64);
            for &byte in buf.get(..n).expect("read within buffer") {
                match field {
                    None if byte == 0 => break 'body,
                    None => field = Some(byte),
                    Some(_) if byte == 0 => field = None,
                    Some(code) => {
                        if let Some((value, cut)) = fields.slot(code) {
                            if value.len() < FIELD {
                                value.push(byte);
                            } else if let Some(cut) = cut {
                                *cut = true;
                            }
                        }
                    },
                }
            }
        }
        if left != 0 {
            self.drain_into(left, &mut buf).await?;
        }
        if let Some(observation) = &self.observation {
            observation.notices.record(fields.finish());
        }
        Ok(())
    }
}

#[test]
fn truncated_notice_replaces_a_partial_character_before_the_ellipsis() {
    let fields = Fields {
        message: b"value \xe2\x82".to_vec(),
        detail: Some(b"a\xffb".to_vec()),
        truncated: [true, false, false],
        ..Fields::default()
    };
    let (_, _, message, detail, _) = fields.finish();
    assert_eq!(message, "value \u{fffd}\u{2026}");
    assert_eq!(detail.as_deref(), Some("a\u{fffd}b"));
}
