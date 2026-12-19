use super::*;

pub fn runner_child_availability(pid: u32) -> Availability {
    let Some(pid) = Pid::from_raw(pid as i32) else {
        return Availability::Error;
    };
    match waitid(
        WaitId::Pid(pid),
        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
    ) {
        Err(error) if error == rustix::io::Errno::CHILD => Availability::NotWaitable,
        Ok(None) => Availability::Alive,
        Ok(Some(_)) => Availability::Exited,
        Err(_) => Availability::Error,
    }
}

pub(super) fn process_availability_diagnostic(
    pid: u32,
) -> (Availability, Option<ProcessObservationError>) {
    let Some(pid) = Pid::from_raw(pid as i32) else {
        return (
            Availability::Error,
            Some(ProcessObservationError::InvalidPid),
        );
    };
    let pidfd = match pidfd_open(pid, PidfdFlags::empty()) {
        Ok(pidfd) => pidfd,
        Err(error) => {
            return (
                Availability::Error,
                Some(ProcessObservationError::PidfdOpen(error.raw_os_error())),
            );
        },
    };
    let mut fds = [PollFd::new(&pidfd, PollFlags::IN)];
    loop {
        match poll(&mut fds, Some(&Timespec::default())) {
            Ok(0) => return (Availability::Alive, None),
            Ok(_) if fds[0].revents().contains(PollFlags::IN) => {
                return (Availability::Exited, None);
            },
            Ok(_) => {
                return (
                    Availability::Error,
                    Some(ProcessObservationError::UnexpectedReadiness(
                        fds[0].revents().bits(),
                    )),
                );
            },
            Err(error) if error == rustix::io::Errno::INTR => continue,
            Err(error) => {
                return (
                    Availability::Error,
                    Some(ProcessObservationError::Poll(error.raw_os_error())),
                );
            },
        }
    }
}

pub(super) fn child_command(executable: &Path, root: &Path) -> Command {
    let mut command = Command::new(executable);
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root.join("tmp"))
        .env("LC_ALL", "C")
        .env("NO_COLOR", "1");
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    if let Some(path) = std::env::var_os("LD_LIBRARY_PATH") {
        command.env("LD_LIBRARY_PATH", path);
    }
    if let Some(backtrace) = std::env::var_os("RUST_BACKTRACE") {
        command.env("RUST_BACKTRACE", backtrace);
    }
    command
}

pub(super) fn fixture_env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|error| format!("read fixture environment {name}: {error}"))
}

pub(super) fn process_control_group(pid: u32) -> Result<String, String> {
    let path = format!("/proc/{pid}/cgroup");
    let contents = fs::read_to_string(&path).map_err(|error| format!("read {path}: {error}"))?;
    contents
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(str::to_owned)
        .ok_or_else(|| format!("{path} has no unified cgroup entry"))
}

pub(super) fn process_parent(pid: u32) -> Result<u32, String> {
    let path = format!("/proc/{pid}/status");
    let contents = fs::read_to_string(&path).map_err(|error| format!("read {path}: {error}"))?;
    contents
        .lines()
        .find_map(|line| line.strip_prefix("PPid:\t"))
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| format!("{path} has no PPid"))
}

pub(super) fn verify_role_process(pid: u32, parent: u32, cgroup: &str) -> Result<(), String> {
    if process_parent(pid)? != parent {
        return Err(format!("fixture process {pid} has unexpected parent"));
    }
    if process_control_group(pid)? != cgroup {
        return Err(format!(
            "fixture process {pid} is outside its service cgroup"
        ));
    }
    Ok(())
}

pub(super) fn cgroup_path(control_group: &str) -> Result<PathBuf, String> {
    let path = Path::new(control_group);
    if !path.is_absolute()
        || !control_group.starts_with("/user.slice/")
        || path.components().any(|component| {
            matches!(
                component,
                std::path::Component::CurDir | std::path::Component::ParentDir
            )
        })
    {
        return Err(format!(
            "service control group is not a clean user.slice path: {control_group:?}"
        ));
    }
    let relative = path
        .strip_prefix("/")
        .map_err(|error| format!("strip cgroup root from {control_group:?}: {error}"))?;
    Ok(Path::new("/sys/fs/cgroup").join(relative))
}

impl std::fmt::Display for CgroupProcessError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(detail) | Self::Io(detail) | Self::Invalid(detail) => {
                formatter.write_str(detail)
            },
        }
    }
}

pub(super) fn cgroup_process_read_error(path: &Path, error: io::Error) -> CgroupProcessError {
    let detail = format!(
        "read service cgroup process list {}: {error}",
        path.display()
    );
    if error.kind() != io::ErrorKind::NotFound {
        return CgroupProcessError::Io(detail);
    }
    let cgroup_root = Path::new("/sys/fs/cgroup");
    match fs::metadata(cgroup_root) {
        Ok(metadata) if metadata.is_dir() => {},
        Ok(_) => {
            return CgroupProcessError::Io(format!(
                "cgroup filesystem root {} is not a directory",
                cgroup_root.display()
            ));
        },
        Err(error) => {
            return CgroupProcessError::Io(format!(
                "inspect cgroup filesystem root {}: {error}",
                cgroup_root.display()
            ));
        },
    }
    let Some(group_path) = path.parent() else {
        return CgroupProcessError::Invalid(format!(
            "service cgroup process path has no parent: {}",
            path.display()
        ));
    };
    match fs::metadata(group_path) {
        Err(parent_error) if parent_error.kind() == io::ErrorKind::NotFound => {
            CgroupProcessError::NotFound(detail)
        },
        Err(parent_error) => CgroupProcessError::Io(format!(
            "inspect service cgroup {}: {parent_error}",
            group_path.display()
        )),
        Ok(metadata) if metadata.is_dir() => CgroupProcessError::Io(format!(
            "cgroup.procs is missing from existing service cgroup {}",
            group_path.display()
        )),
        Ok(_) => CgroupProcessError::Io(format!(
            "service cgroup path {} is not a directory",
            group_path.display()
        )),
    }
}

pub(super) fn cgroup_processes(control_group: &str) -> Result<Vec<u32>, CgroupProcessError> {
    let path = cgroup_path(control_group).map_err(CgroupProcessError::Invalid)?;
    let path = path.join("cgroup.procs");
    let contents =
        fs::read_to_string(&path).map_err(|error| cgroup_process_read_error(&path, error))?;
    contents
        .lines()
        .map(|line| {
            let pid = line.parse::<u32>().map_err(|error| {
                CgroupProcessError::Invalid(format!("invalid cgroup pid {line:?}: {error}"))
            })?;
            if pid == 0 {
                return Err(CgroupProcessError::Invalid(
                    "fixture cgroup contains PID 0".to_owned(),
                ));
            }
            Ok(pid)
        })
        .collect()
}

pub(super) fn read_cgroup_limit(path: &Path) -> Result<u64, String> {
    let value = fs::read_to_string(path)
        .map_err(|error| format!("read cgroup limit {}: {error}", path.display()))?;
    value
        .trim()
        .parse()
        .map_err(|error| format!("parse cgroup limit {}={value:?}: {error}", path.display()))
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum CgroupProcessError {
    NotFound(String),
    Io(String),
    Invalid(String),
}
