use std::num::NonZeroU32;

const MIB: u64 = 1024 * 1024;
const RESERVED_MIB: u64 = 2048;
const DEFAULT_JOB_MEMORY_MIB: NonZeroU32 = NonZeroU32::new(3584).unwrap();

#[derive(Clone, Copy, Debug)]
pub(crate) struct BuildProfile {
    cpus: usize,
    memory_mib: Option<u64>,
}

impl BuildProfile {
    pub(crate) fn detect() -> Self {
        Self {
            cpus: std::thread::available_parallelism()
                .map_or_else(|_| num_cpus::get(), |cpus| cpus.get()),
            memory_mib: physical_memory_bytes().map(|bytes| bytes / MIB),
        }
    }

    pub(crate) fn default_jobs(self) -> usize {
        self.memory_jobs(DEFAULT_JOB_MEMORY_MIB)
            .map_or(self.cpus, |jobs| jobs.min(self.cpus))
    }

    pub(crate) fn memory_jobs(self, memory_mib_per_job: NonZeroU32) -> Option<usize> {
        let usable = self.memory_mib?.saturating_sub(RESERVED_MIB);
        let jobs = usable / u64::from(memory_mib_per_job.get());
        Some(usize::try_from(jobs).unwrap_or(usize::MAX).max(1))
    }
}

#[cfg(target_os = "linux")]
fn physical_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .split_ascii_whitespace()
        .next()?
        .parse()
        .ok()?;
    let installed = kib.checked_mul(1024)?;
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    Some(cgroup_memory_limit(&cgroups).map_or(installed, |limit| installed.min(limit)))
}

#[cfg(target_os = "linux")]
fn cgroup_memory_limit(cgroups: &str) -> Option<u64> {
    use std::path::{Component, Path};

    cgroups
        .lines()
        .filter_map(|line| {
            let (_, rest) = line.split_once(':')?;
            let (controllers, group) = rest.split_once(':')?;
            let (root, limit_file) = if controllers.is_empty() {
                (Path::new("/sys/fs/cgroup"), "memory.max")
            } else if controllers.split(',').any(|name| name == "memory") {
                (Path::new("/sys/fs/cgroup/memory"), "memory.limit_in_bytes")
            } else {
                return None;
            };
            let relative = Path::new(group.trim_start_matches('/'));
            // A process outside the mounted namespace may have a relative
            // cgroup path. In that case only the mounted root is accessible.
            let group_dir = if relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            {
                root.join(relative)
            } else {
                root.to_owned()
            };
            group_dir
                .ancestors()
                .take_while(|dir| dir.starts_with(root))
                .filter_map(|dir| std::fs::read_to_string(dir.join(limit_file)).ok())
                .filter_map(|value| value.trim().parse().ok())
                .min()
        })
        .min()
}

#[cfg(windows)]
fn physical_memory_bytes() -> Option<u64> {
    use windows::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    let mut status = MEMORYSTATUSEX {
        dwLength: std::mem::size_of::<MEMORYSTATUSEX>() as u32,
        ..Default::default()
    };
    unsafe { GlobalMemoryStatusEx(&mut status) }.ok()?;
    Some(status.ullTotalPhys)
}

#[cfg(not(any(target_os = "linux", windows)))]
fn physical_memory_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrency_scales_with_memory_and_cpus() {
        let project_memory = NonZeroU32::new(6144).unwrap();
        let wsl = BuildProfile {
            cpus: 24,
            memory_mib: Some(31 * 1024),
        };
        assert_eq!(wsl.default_jobs(), 8);
        assert_eq!(wsl.memory_jobs(project_memory), Some(4));

        let large = BuildProfile {
            cpus: 32,
            memory_mib: Some(128 * 1024),
        };
        assert_eq!(large.default_jobs(), 32);
        assert_eq!(large.memory_jobs(project_memory), Some(21));

        let small = BuildProfile {
            cpus: 8,
            memory_mib: Some(4 * 1024),
        };
        assert_eq!(small.default_jobs(), 1);
        assert_eq!(small.memory_jobs(project_memory), Some(1));

        let unknown = BuildProfile {
            cpus: 12,
            memory_mib: None,
        };
        assert_eq!(unknown.default_jobs(), 12);
        assert_eq!(unknown.memory_jobs(project_memory), None);
    }
}
