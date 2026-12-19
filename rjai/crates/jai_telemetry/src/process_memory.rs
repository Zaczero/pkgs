#[cfg(target_os = "linux")]
use std::collections::BTreeMap;

use crate::MemoryMarker;

#[cfg(target_os = "linux")]
pub(crate) fn sample_process_memory() -> Option<MemoryMarker> {
    let root = std::process::id();
    let mut children = BTreeMap::<u32, Vec<u32>>::new();
    let entries = std::fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(status) = std::fs::read_to_string(entry.path().join("status")) else {
            continue;
        };
        let parent = status.lines().find_map(|line| {
            line.strip_prefix("PPid:")
                .and_then(|value| value.trim().parse::<u32>().ok())
        });
        if let Some(parent) = parent {
            children.entry(parent).or_default().push(pid);
        }
    }
    let mut pids = Vec::new();
    let mut queue = vec![root];
    while let Some(pid) = queue.pop() {
        pids.push(pid);
        if let Some(next) = children.get(&pid) {
            queue.extend(next.iter().copied());
        }
    }
    pids.sort_unstable();
    pids.dedup();
    let mut rss = 0u64;
    let mut pss = 0u64;
    let mut pss_complete = true;
    let mut observed = false;
    for pid in pids {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok();
        let Some(status) = status else {
            continue;
        };
        if let Some(value) = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:").and_then(parse_kib))
        {
            rss = rss.saturating_add(value);
            observed = true;
        }
        match std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")) {
            Ok(smaps) => {
                if let Some(value) = smaps
                    .lines()
                    .find_map(|line| line.strip_prefix("Pss:").and_then(parse_kib))
                {
                    pss = pss.saturating_add(value);
                } else {
                    pss_complete = false;
                }
            },
            Err(_) => pss_complete = false,
        }
    }
    observed.then_some(MemoryMarker {
        allocated_bytes: None,
        live_bytes: None,
        peak_bytes: None,
        rss_bytes: Some(rss),
        pss_bytes: pss_complete.then_some(pss),
        synchronized: true,
    })
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn sample_process_memory() -> Option<MemoryMarker> {
    None
}

#[cfg(target_os = "linux")]
fn parse_kib(value: &str) -> Option<u64> {
    value
        .trim()
        .strip_suffix(" kB")
        .or_else(|| value.trim().strip_suffix(" KB"))
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|value| value.saturating_mul(1024))
}
