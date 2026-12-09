mod activity;
mod perf;
mod sys;

use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::fmt::NumBuffer;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _};
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub use activity::{Activity, Sample, Task};
pub use perf::Counter;
use serde::Serialize;
pub use sys::check_jobserver;

#[derive(Clone, Copy, Debug)]
pub enum InvocationKind {
    Command,
    Hook,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    Success,
    Exit { code: i32 },
    Signal { signal: i32 },
    Timeout,
    Interrupted { signal: i32 },
    ExecError { errno: i32 },
    BackgroundDescendants,
}

#[derive(Clone, Debug)]
pub struct Command {
    pub argv: Vec<OsString>,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    #[serde(serialize_with = "decimal")]
    pub elapsed_ns: u64,
    #[serde(serialize_with = "decimal")]
    pub release_ns: u64,
    #[serde(serialize_with = "decimal")]
    pub post_exit_drain_ns: u64,
    pub descendants_survived: bool,
    pub cleanup_incomplete: bool,
    #[serde(serialize_with = "decimal")]
    pub user_ns: u64,
    #[serde(serialize_with = "decimal")]
    pub system_ns: u64,
    pub max_rss_bytes: u64,
    pub launch_max_rss_bytes: Option<u64>,
    pub minor_faults: i64,
    pub major_faults: i64,
    pub voluntary_switches: i64,
    pub involuntary_switches: i64,
    pub outcome: Outcome,
    pub counters: Vec<perf::Counter>,
    pub activity: Activity,
    pub diagnostics: Diagnostics,
}

impl Outcome {
    pub const fn success(self) -> bool {
        matches!(self, Self::Success)
    }
}

#[derive(Debug, Default)]
struct CapturedDiagnostics {
    first: Vec<u8>,
    last: VecDeque<u8>,
}

#[derive(Debug, Default)]
pub struct Diagnostics {
    captured: Option<Box<CapturedDiagnostics>>,
    /// Discarded diagnostic bytes, clamped at u64::MAX.
    pub omitted_bytes: u64,
    pub pipe_still_open: bool,
}

impl Serialize for Diagnostics {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct as _;

        let mut fields = serializer.serialize_struct("Diagnostics", 4)?;
        if let Some(captured) = &self.captured {
            fields.serialize_field("first", &captured.first)?;
            fields.serialize_field("last", &captured.last)?;
        } else {
            fields.serialize_field("first", &[0_u8; 0][..])?;
            fields.serialize_field("last", &[0_u8; 0][..])?;
        }
        fields.serialize_field("omitted_bytes", &self.omitted_bytes)?;
        fields.serialize_field("pipe_still_open", &self.pipe_still_open)?;
        fields.end()
    }
}

impl Diagnostics {
    pub const CAPTURE_BYTES: usize = 32 * 1024;
    pub const MAX_HEAP_BYTES: usize = size_of::<CapturedDiagnostics>() + 2 * Self::CAPTURE_BYTES;

    pub fn first(&self) -> &[u8] {
        self.captured
            .as_deref()
            .map_or(&[], |captured| &captured.first)
    }

    pub fn last(&self) -> Option<&VecDeque<u8>> {
        self.captured.as_deref().map(|captured| &captured.last)
    }

    pub fn heap_bytes(&self) -> usize {
        self.captured.as_deref().map_or(0, |captured| {
            size_of::<CapturedDiagnostics>()
                .checked_add(captured.first.capacity())
                .and_then(|bytes| bytes.checked_add(captured.last.capacity()))
                .expect("diagnostic allocation fits usize")
        })
    }

    pub fn discard(&mut self) {
        self.captured = None;
    }

    pub fn push(&mut self, bytes: &[u8]) {
        const CAPACITY: usize = Diagnostics::CAPTURE_BYTES;
        if bytes.is_empty() {
            return;
        }
        let captured = self.captured.get_or_insert_with(|| {
            Box::new(CapturedDiagnostics {
                first: Vec::with_capacity(CAPACITY),
                last: VecDeque::new(),
            })
        });
        let front = CAPACITY
            .checked_sub(captured.first.len())
            .expect("diagnostic prefix fits capture budget")
            .min(bytes.len());
        let (first, tail) = bytes.split_at(front);
        captured.first.extend_from_slice(first);
        if tail.is_empty() {
            return;
        }
        if captured.last.capacity() < CAPACITY {
            captured.last.reserve_exact(
                CAPACITY
                    .checked_sub(captured.last.len())
                    .expect("diagnostic tail fits capture budget"),
            );
        }
        let removed = captured
            .last
            .len()
            .checked_add(tail.len())
            .expect("one bounded read fits diagnostic accounting")
            .saturating_sub(CAPACITY);
        drop(captured.last.drain(..removed));
        self.omitted_bytes = self.omitted_bytes.saturating_add(removed as u64);
        captured.last.extend(tail);
    }

    fn drain(&mut self, pipe: &mut File) -> io::Result<bool> {
        let mut buffer = [0_u8; 8192];
        // Bound each readiness turn so an endless writer cannot starve exit/timeout.
        for _ in 0..16 {
            match pipe.read(&mut buffer) {
                Ok(0) => return Ok(true),
                Ok(n) => self.push(buffer.split_at(n).0),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {},
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }
}

enum Termination {
    Running,
    Escalating {
        outcome: Outcome,
        deadline: Option<Instant>,
    },
    Killed(Outcome),
}

pub struct Runner {
    signals: OwnedFd,
    original_mask: libc::sigset_t,
    pub interrupted: Option<i32>,
    counters: perf::Policy,
    observe: bool,
    null: File,
}

impl Runner {
    pub fn new(observe: bool) -> io::Result<Self> {
        let null = File::options().read(true).write(true).open("/dev/null")?;
        let null = File::from(sys::above_stdio(null.into())?);
        sys::subreaper()?;
        let counters = perf::Policy::new();
        let (signals, original_mask) = sys::signals()?;
        Ok(Self {
            signals,
            original_mask,
            interrupted: None,
            counters,
            observe,
            null,
        })
    }

    pub const fn counter_policy(&self) -> &perf::Policy {
        &self.counters
    }

    pub fn collect_signals(&mut self) -> io::Result<()> {
        while let Some(signal) = sys::read_signal(&self.signals)? {
            if signal != libc::SIGCHLD {
                self.interrupted = Some(signal);
            }
        }
        Ok(())
    }

    pub fn invoke(
        &mut self,
        command: &Command,
        input: Option<&Path>,
        timeout: Option<Duration>,
        environment: &[(String, String)],
        kind: InvocationKind,
    ) -> io::Result<Observation> {
        let observe = self.observe && matches!(kind, InvocationKind::Command);
        let argv: Vec<_> = command
            .argv
            .iter()
            .map(|arg| CString::new(arg.as_bytes()).map_err(io::Error::other))
            .collect::<io::Result<_>>()?;
        let program = argv
            .first()
            .ok_or_else(|| io::Error::other("empty command"))?;
        let paths = executable_paths(OsStr::from_bytes(program.as_bytes()))?;
        let mut env: Vec<(OsString, OsString)> = std::env::vars_os().collect();
        for (key, value) in environment {
            env.retain(|(name, _)| name != key.as_str());
            env.push((key.into(), value.into()));
        }
        let env: Vec<_> = env
            .into_iter()
            .map(|(key, value)| {
                let mut bytes = key.as_bytes().to_vec();
                bytes.push(b'=');
                bytes.extend_from_slice(value.as_bytes());
                CString::new(bytes).map_err(io::Error::other)
            })
            .collect::<io::Result<_>>()?;
        let mut argv_ptr: Vec<_> = argv.iter().map(|s| s.as_ptr()).collect();
        argv_ptr.push(std::ptr::null());
        let mut env_ptr: Vec<_> = env.iter().map(|s| s.as_ptr()).collect();
        env_ptr.push(std::ptr::null());
        let input = input
            .map(|path| {
                let file = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(path)?;
                sys::above_stdio(file.into()).map(File::from)
            })
            .transpose()?;
        if let Some(file) = &input
            && !file.metadata()?.is_file()
        {
            return Err(io::Error::other("--input must name a regular file"));
        }
        let (stderr_read, stderr_write) = sys::pipe()?;
        let (release_read, release_write) = sys::launch_channel()?;
        let (exec_read, exec_write) = sys::pipe()?;
        sys::nonblocking(&stderr_read)?;
        sys::nonblocking(&exec_read)?;
        sys::nonblocking(&release_write)?;
        let mut diagnostics = Diagnostics::default();
        let mut sampler = activity::Sampler::new(observe);
        let launch = sys::Launch {
            input: input.as_ref().unwrap_or(&self.null).as_raw_fd(),
            output: if matches!(kind, InvocationKind::Hook) {
                stderr_write.as_raw_fd()
            } else {
                self.null.as_raw_fd()
            },
            error: stderr_write.as_raw_fd(),
            release: release_read.as_raw_fd(),
            release_write: release_write.as_raw_fd(),
            exec_error: exec_write.as_raw_fd(),
            mask: &self.original_mask,
            paths: &paths,
            argv: &argv_ptr,
            env: &env_ptr,
        };
        let start = Instant::now();
        let pid = sys::spawn(&launch)?;
        let mut child = sys::Child::new(pid);
        drop(stderr_write);
        drop(release_read);
        drop(exec_write);
        let pidfd = sys::pidfd(pid.get())?;
        let events = observe.then(|| self.counters.attach(pid.get()));
        let release_ns = start.elapsed().as_nanos() as u64;
        sys::release(&release_write)?;
        // The forked child owns independent copies of the launch storage.
        drop((argv, paths, env, argv_ptr, env_ptr, input));
        let mut launch_channel = File::from(release_write);
        let mut stderr = File::from(stderr_read);
        let mut exec_pipe = File::from(exec_read);
        let mut eof = false;
        let mut termination = Termination::Running;
        let mut next_sample = start
            .checked_add(Duration::from_millis(100))
            .expect("sampling deadline");
        let (status, usage, elapsed) = loop {
            self.collect_signals()?;
            let now = Instant::now();
            match termination {
                Termination::Running => {
                    if let Some(signal) = self.interrupted {
                        child.signal(signal);
                        sampler.signal(signal);
                        termination = Termination::Escalating {
                            outcome: Outcome::Interrupted { signal },
                            deadline: now.checked_add(Duration::from_millis(250)),
                        };
                    } else if timeout.is_some_and(|limit| now.duration_since(start) >= limit) {
                        child.signal(libc::SIGTERM);
                        sampler.signal(libc::SIGTERM);
                        termination = Termination::Escalating {
                            outcome: Outcome::Timeout,
                            deadline: now.checked_add(Duration::from_millis(250)),
                        };
                    }
                },
                Termination::Escalating { outcome, deadline }
                    if deadline.is_some_and(|end| now >= end) =>
                {
                    child.signal(libc::SIGKILL);
                    sampler.signal(libc::SIGKILL);
                    termination = Termination::Killed(outcome);
                },
                Termination::Escalating { .. } | Termination::Killed(_) => {},
            }
            if let Some((status, usage)) = child.try_wait()? {
                break (status, usage, start.elapsed());
            }
            if !eof {
                eof = diagnostics.drain(&mut stderr)?;
            }
            if observe && now >= next_sample {
                let interval = sampler.sample(pid.get(), start);
                next_sample = Instant::now()
                    .checked_add(interval)
                    .expect("bounded observer deadline");
            }
            let mut deadline = observe.then_some(next_sample);
            match termination {
                Termination::Running => {
                    if let Some(limit) = timeout {
                        let end = start.checked_add(limit).expect("representable timeout");
                        deadline = Some(deadline.map_or(end, |d| d.min(end)));
                    }
                },
                Termination::Escalating {
                    deadline: Some(end),
                    ..
                } => {
                    deadline = Some(deadline.map_or(end, |d| d.min(end)));
                },
                Termination::Escalating { deadline: None, .. } | Termination::Killed(_) => {},
            }
            sys::poll(&pidfd, &self.signals, (!eof).then_some(&stderr), deadline)?;
        };
        let reason = match termination {
            Termination::Running => None,
            Termination::Escalating { outcome, .. } | Termination::Killed(outcome) => Some(outcome),
        };
        let counters = events.map_or_else(Vec::new, perf::Events::finish);
        let mut launch_rss = [0_u8; 8];
        let launch_max_rss_bytes = match launch_channel.read_exact(&mut launch_rss) {
            Ok(()) => Some(u64::from_ne_bytes(launch_rss)),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => None,
            Err(error) => return Err(error),
        };
        let mut error_bytes = [0_u8; 4];
        let exec_error = match exec_pipe.read(&mut error_bytes) {
            Ok(4) => Some(i32::from_ne_bytes(error_bytes)),
            Ok(0) => None,
            Ok(_) => return Err(io::Error::other("incomplete exec error record")),
            Err(error) => return Err(error),
        };
        let mut outcome = reason.unwrap_or_else(|| {
            exec_error.map_or_else(
                || {
                    if libc::WIFEXITED(status) {
                        let code = libc::WEXITSTATUS(status);
                        if code == 0 {
                            Outcome::Success
                        } else {
                            Outcome::Exit { code }
                        }
                    } else {
                        Outcome::Signal {
                            signal: libc::WTERMSIG(status),
                        }
                    }
                },
                |errno| Outcome::ExecError { errno },
            )
        });
        let drain_start = Instant::now();
        let drain_deadline = drain_start
            .checked_add(Duration::from_millis(100))
            .expect("drain deadline");
        while !eof && Instant::now() < drain_deadline {
            eof = diagnostics.drain(&mut stderr)?;
            if !eof {
                sys::poll_pipe(&stderr, drain_deadline)?;
            }
        }
        diagnostics.pipe_still_open = !eof;
        let post_exit_drain_ns = drain_start.elapsed().as_nanos() as u64;
        let survivors = sys::reap_descendants()?;
        let mut cleanup_incomplete = false;
        if survivors && matches!(outcome, Outcome::Timeout | Outcome::Interrupted { .. }) {
            sys::kill_adopted()?;
            cleanup_incomplete = sys::reap_descendants()?;
        } else if survivors && outcome.success() {
            outcome = Outcome::BackgroundDescendants;
        }
        Ok(Observation {
            elapsed_ns: u64::try_from(elapsed.as_nanos()).map_err(io::Error::other)?,
            release_ns,
            post_exit_drain_ns,
            descendants_survived: survivors,
            cleanup_incomplete,
            user_ns: sys::timeval_ns(usage.ru_utime)?,
            system_ns: sys::timeval_ns(usage.ru_stime)?,
            max_rss_bytes: u64::try_from(usage.ru_maxrss)
                .map_err(io::Error::other)?
                .checked_mul(1024)
                .ok_or_else(|| io::Error::other("peak RSS byte count overflows"))?,
            launch_max_rss_bytes,
            minor_faults: usage.ru_minflt,
            major_faults: usage.ru_majflt,
            voluntary_switches: usage.ru_nvcsw,
            involuntary_switches: usage.ru_nivcsw,
            outcome,
            counters,
            activity: sampler.finish(),
            diagnostics,
        })
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        sys::restore_mask(&self.original_mask);
    }
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde serialize_with requires a reference"
)]
pub fn decimal<S: serde::Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    let mut buffer = NumBuffer::new();
    serializer.serialize_str(value.format_into(&mut buffer))
}

fn executable_paths(program: &OsStr) -> io::Result<Vec<CString>> {
    if program.is_empty() {
        return Err(io::Error::other("empty executable"));
    }
    if program.as_bytes().contains(&b'/') {
        Ok(vec![
            CString::new(program.as_bytes()).map_err(io::Error::other)?,
        ])
    } else {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_else(|| "/bin:/usr/bin".into()))
            .map(|directory| {
                CString::new(directory.join(program).as_os_str().as_bytes())
                    .map_err(io::Error::other)
            })
            .collect()
    }
}

pub fn shell() -> io::Result<OsString> {
    for path in executable_paths(OsStr::new("sh"))? {
        let path = PathBuf::from(OsStr::from_bytes(path.as_bytes()));
        if fs::metadata(&path).is_ok_and(|meta| meta.is_file()) && sys::executable(&path) {
            return Ok(path.into_os_string());
        }
    }
    Err(io::Error::other("cannot resolve sh through PATH"))
}

#[cfg(test)]
mod tests {
    use super::{Command, InvocationKind, Runner};

    #[test]
    #[cfg_attr(
        miri,
        ignore = "requires subprocesses and live procfs memory accounting"
    )]
    fn launch_rss_exposes_inherited_parent_memory() {
        let mut runner = Runner::new(false).expect("runner");
        let command = Command {
            argv: vec!["true".into()],
        };
        let before = runner
            .invoke(&command, None, None, &[], InvocationKind::Command)
            .expect("baseline invocation");
        let retained = vec![7_u8; 64 * 1024 * 1024];
        std::hint::black_box(&retained);
        let after = runner
            .invoke(&command, None, None, &[], InvocationKind::Command)
            .expect("invocation with retained observations");
        std::hint::black_box(&retained);
        assert!(before.outcome.success() && after.outcome.success());
        let initial = before.launch_max_rss_bytes.expect("initial launch floor");
        let inflated = after.launch_max_rss_bytes.expect("inflated launch floor");
        assert!(
            inflated >= initial.checked_add(32 * 1024 * 1024).unwrap(),
            "inherited allocation not identified: {initial} -> {inflated}"
        );
        assert!(after.max_rss_bytes >= inflated);
    }
}
