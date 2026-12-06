//! Process-wide access-log writer. Producers submit complete records without
//! waiting for the sink; the writer drains them in admission order.

#[cfg(all(test, unix))]
mod tests {
    use super::{CAPACITY, LogSink, write_batch};
    use crate::config::LogFormat;

    #[rstest::rstest]
    #[case::text(LogFormat::Text, "dropped 3 access log lines: sink too slow")]
    #[case::json(
        LogFormat::Json,
        "{\"level\":\"error\",\"event\":\"failed\",\"pid\":PID,\"subject\":\"access log sink\",\"detail\":\"sink too slow\",\"dropped_lines\":3}"
    )]
    fn saturated_sink_reports_drops_after_accepted_lines(
        #[case] format: LogFormat,
        #[case] notice: &str,
    ) {
        const PADDING: usize = CAPACITY - "{\"event\":\"request\",\"target\":\"\"}\n".len();
        let sink = LogSink::new();
        let mut output = tempfile::NamedTempFile::new().unwrap();
        let oversized = format!(
            "{{\"event\":\"request\",\"target\":\"{}\"}}\n",
            "x".repeat(PADDING),
        );
        sink.enqueue(format, oversized.as_bytes());
        for _ in 0..3 {
            sink.enqueue(format, b"{\"event\":\"request\",\"target\":\"/dropped\"}\n");
        }

        sink.drain_once(&mut output, usize::MAX);
        sink.enqueue(format, b"{\"event\":\"request\",\"target\":\"/after\"}\n");
        sink.enqueue(format, b"{\"event\":\"request\",\"target\":\"/batch\"}\n");
        sink.drain_once(&mut output, usize::MAX);

        let actual = std::fs::read_to_string(output.path()).unwrap();
        let mut lines = actual.lines();
        let notice = notice.replace("PID", &std::process::id().to_string());
        assert_eq!(lines.next(), Some(oversized.trim_end()));
        assert_eq!(lines.next(), Some(notice.as_str()));
        assert_eq!(
            lines.next(),
            Some("{\"event\":\"request\",\"target\":\"/after\"}")
        );
        assert_eq!(
            lines.next(),
            Some("{\"event\":\"request\",\"target\":\"/batch\"}")
        );
        assert_eq!(lines.next(), None);
    }

    #[test]
    fn saturated_sink_keeps_each_servers_notice_format() {
        let sink = LogSink::new();
        sink.enqueue(LogFormat::Text, &vec![b'x'; CAPACITY + 1]);
        sink.enqueue(LogFormat::Json, &vec![b'x'; CAPACITY + 1]);
        sink.enqueue(LogFormat::Json, &vec![b'x'; CAPACITY + 1]);

        let mut output = Vec::new();
        sink.drain_once(&mut output, usize::MAX);
        let output = String::from_utf8(output).unwrap();
        let mut lines = output.lines();
        assert_eq!(
            lines.next(),
            Some("dropped 1 access log lines: sink too slow")
        );
        let json = lines.next().unwrap();
        assert!(json.starts_with("{\"level\":\"error\",\"event\":\"failed\","));
        assert!(json.contains("\"dropped_lines\":2"));
    }

    #[test]
    fn batches_split_only_between_complete_lines() {
        #[derive(Default)]
        struct Writes(Vec<Vec<u8>>);
        impl std::io::Write for Writes {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.push(data.to_vec());
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut output = Writes::default();
        write_batch(&mut output, b"aa\nb\nlonger\ndd\ne\n", 5).unwrap();
        assert_eq!(output.0, [b"aa\nb\n".as_slice(), b"longer\n", b"dd\ne\n"]);
    }
}

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use std::{io, mem, thread};

use parking_lot::{Condvar, Mutex};

use super::Event;
use crate::config::LogFormat;

/// Initial capacity of each of the two buffers (pending and in flight).
const INITIAL_CAPACITY: usize = 32 * 1024;
/// Byte limit per buffer. Lines that do not fit are dropped whole, including
/// individual lines larger than the budget.
const CAPACITY: usize = 1 << 20;
/// Give sparse arrivals time to share a wake and a write, but do not wait
/// for the timer once enough data is buffered to make a useful batch.
const BATCH_BYTES: usize = 4 * 1024;
const BATCH_DELAY: Duration = Duration::from_millis(1);

/// Set only once a writer thread exists to drain it, so a queued line always
/// has something that will write it.
static SINK: OnceLock<Arc<LogSink>> = OnceLock::new();
static START: Mutex<()> = Mutex::new(());

struct Pending {
    lines: Vec<u8>,
    /// Buffer handed back by the writer, reused for the next batch.
    spare: Vec<u8>,
    /// The writer holds a batch it has not finished writing. A flush that
    /// only looked at `lines` would return while that batch is still in
    /// flight, and the process could exit before it reached the file.
    writing: bool,
    dropped_text: u64,
    dropped_json: u64,
}

struct LogSink {
    pending: Mutex<Pending>,
    /// Signalled when work first arrives or the batch reaches its target size.
    ready: Condvar,
    /// Signalled when the writer has drained everything it took.
    drained: Condvar,
}

/// Start the one process-wide writer after any supervisor fork, before serving.
/// Do not silently fall back to request-path writes if thread creation fails.
pub(crate) fn start() -> io::Result<()> {
    let _start = START.lock();
    if SINK.get().is_none() {
        let sink = Arc::new(LogSink::new());
        let writer = Arc::clone(&sink);
        thread::Builder::new()
            .name("h2corn-access-log".to_owned())
            .spawn(move || drain_forever(&writer))?;
        SINK.get_or_init(|| sink);
    }
    Ok(())
}

/// Queue one formatted line; serving with access logging requires `start`.
pub(crate) fn write_line(format: LogFormat, line: &[u8]) {
    if let Some(sink) = SINK.get() {
        sink.enqueue(format, line);
    }
}

/// Wait for queued lines to reach stderr, giving up after `timeout`.
///
/// Called on graceful shutdown so a worker's last requests are logged.
pub(crate) fn flush(timeout: Duration) {
    let Some(sink) = SINK.get() else {
        return;
    };
    let deadline = Instant::now()
        .checked_add(timeout)
        .expect("log flush timeout fits monotonic clock");
    let mut pending = sink.pending.lock();
    while pending.has_work() || pending.writing {
        if sink.drained.wait_until(&mut pending, deadline).timed_out() {
            return;
        }
    }
}

#[cfg(unix)]
struct StderrFd(io::Stderr);

#[cfg(unix)]
impl io::Write for StderrFd {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        // Unlike `Stderr::write`, this does not hold Rust's process-wide
        // stderr lock while the kernel waits for a collector to read.
        Ok(rustix::io::write(&self.0, data)?)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn drain_forever(sink: &LogSink) -> ! {
    let stderr = io::stderr();
    #[cfg(unix)]
    let (mut output, limit) = {
        use rustix::fs::{FileType, fstat};

        let limit = match fstat(&stderr).map(|stat| FileType::from_raw_mode(stat.st_mode)) {
            Ok(FileType::Fifo | FileType::Socket) => {
                // POSIX minimum on other Unix targets. The socket limit avoids
                // very large stream writes but cannot guarantee atomicity.
                #[cfg(target_os = "linux")]
                let size = rustix::pipe::PIPE_BUF;
                #[cfg(not(target_os = "linux"))]
                let size = 512;
                size
            },
            _ => usize::MAX,
        };
        (StderrFd(stderr), limit)
    };
    #[cfg(not(unix))]
    let (mut output, limit) = (stderr, usize::MAX);
    loop {
        sink.drain_once(&mut output, limit);
    }
}

fn write_batch(output: &mut impl io::Write, mut batch: &[u8], limit: usize) -> io::Result<()> {
    while batch.len() > limit {
        let end = batch
            .get(..limit)
            .and_then(|prefix| memchr::memrchr(b'\n', prefix))
            .or_else(|| memchr::memchr(b'\n', batch))
            .map_or(batch.len(), |i| i.wrapping_add(1));
        let (prefix, rest) = batch.split_at(end);
        output.write_all(prefix)?;
        batch = rest;
    }
    output.write_all(batch)
}

impl Pending {
    const fn has_work(&self) -> bool {
        !self.lines.is_empty() || self.dropped_text != 0 || self.dropped_json != 0
    }
}

impl LogSink {
    fn new() -> Self {
        Self {
            pending: Mutex::new(Pending {
                lines: Vec::with_capacity(INITIAL_CAPACITY),
                spare: Vec::with_capacity(INITIAL_CAPACITY),
                writing: false,
                dropped_text: 0,
                dropped_json: 0,
            }),
            ready: Condvar::new(),
            drained: Condvar::new(),
        }
    }

    fn enqueue(&self, format: LogFormat, line: &[u8]) {
        let mut pending = self.pending.lock();
        let was_empty = !pending.has_work();
        let len = pending.lines.len();
        // The pending length is capped on every append. Only add the line's
        // length once it is known to fit in the remaining capacity.
        if line.len() > CAPACITY.wrapping_sub(len) {
            let dropped = match format {
                LogFormat::Text => &mut pending.dropped_text,
                LogFormat::Json => &mut pending.dropped_json,
            };
            *dropped = dropped.saturating_add(1);
        } else {
            let capacity = pending.lines.capacity();
            let required = len.wrapping_add(line.len());
            if required > capacity {
                let grown = capacity.saturating_mul(2).max(required).min(CAPACITY);
                pending.lines.reserve_exact(grown.wrapping_sub(len));
            }
            pending.lines.extend_from_slice(line);
        }
        let batch_ready = len < BATCH_BYTES && pending.lines.len() >= BATCH_BYTES;
        drop(pending);
        if was_empty || batch_ready {
            self.ready.notify_one();
        }
    }

    fn drain_once(&self, output: &mut impl io::Write, limit: usize) {
        // The two buffers swap roles every round: producers fill one while the
        // writer drains the other, so a batch never blocks an append.
        let (mut batch, dropped_text, dropped_json) = {
            let mut pending = self.pending.lock();
            while !pending.has_work() {
                self.ready.wait(&mut pending);
            }
            if pending.lines.len() < BATCH_BYTES
                && pending.dropped_text == 0
                && pending.dropped_json == 0
            {
                // One bounded wait per non-empty batch. Producers only wake
                // this waiter at the size threshold; a spurious wake can at
                // worst shorten the hold, not delay the records further.
                let _ = self.ready.wait_for(&mut pending, BATCH_DELAY);
            }
            let spare = mem::take(&mut pending.spare);
            pending.writing = true;
            (
                mem::replace(&mut pending.lines, spare),
                mem::take(&mut pending.dropped_text),
                mem::take(&mut pending.dropped_json),
            )
        };

        drop(write_batch(output, &batch, limit));
        for (format, dropped) in [
            (LogFormat::Text, dropped_text),
            (LogFormat::Json, dropped_json),
        ] {
            if dropped == 0 {
                continue;
            }
            let notice = Event::Failed.encode(
                format,
                format_args!("dropped {dropped} access log lines: sink too slow"),
                |fields| {
                    fields.str("subject", "access log sink");
                    fields.str("detail", "sink too slow");
                    fields.num("dropped_lines", dropped);
                },
            );
            // Enqueueing here could drop the notice into the saturated sink again.
            drop(output.write_all(notice.as_slice()));
        }
        batch.clear();
        let mut pending = self.pending.lock();
        pending.spare = mem::take(&mut batch);
        pending.writing = false;
        if !pending.has_work() {
            self.drained.notify_all();
        }
    }
}
