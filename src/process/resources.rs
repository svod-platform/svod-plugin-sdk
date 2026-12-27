use std::process::Command;

use anyhow::Result;
#[cfg(target_os = "linux")]
use anyhow::ensure;

#[cfg(target_os = "linux")]
use std::{
    fs::{self, File},
    io,
    os::{fd::AsRawFd, unix::process::CommandExt},
    path::PathBuf,
    time::Duration,
};

const ROOT: &str = "SVOD_PLUGIN_CGROUP_ROOT";

pub(super) struct Cgroup {
    #[cfg(target_os = "linux")]
    path: PathBuf,
}

impl Cgroup {
    pub(super) fn configure(command: &mut Command) -> Result<Option<Self>> {
        let Some(root) = std::env::var_os(ROOT) else {
            return Ok(None);
        };
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (root, command);
            anyhow::bail!("plugin cgroups require Linux");
        }
        #[cfg(target_os = "linux")]
        {
            let root = PathBuf::from(root).canonicalize()?;
            ensure!(
                root.join("cgroup.controllers").is_file(),
                "plugin cgroup root must support cgroups v2"
            );
            let memory = limit("SVOD_PLUGIN_MEMORY_BYTES", 512 * 1024 * 1024)?;
            let tasks = limit("SVOD_PLUGIN_PIDS_MAX", 128)?;
            let cpu = limit("SVOD_PLUGIN_CPU_QUOTA_US", 200_000)?;
            ensure!(cpu >= 1000, "plugin CPU quota must be at least 1000 us");
            let path = tempfile::Builder::new()
                .prefix("plugin-")
                .tempdir_in(root)?
                .keep();
            let group = Self { path };
            let _ = File::options()
                .write(true)
                .open(group.path.join("cgroup.kill"))?;
            for (file, value) in [
                ("memory.max", memory.to_string()),
                ("memory.swap.max", "0".into()),
                ("memory.oom.group", "1".into()),
                ("pids.max", tasks.to_string()),
                ("cpu.max", format!("{cpu} 100000")),
            ] {
                fs::write(group.path.join(file), value)?;
            }
            let procs = File::options()
                .write(true)
                .open(group.path.join("cgroup.procs"))?;
            // Attach in the child before exec, so plugin code never runs outside its limits.
            unsafe {
                command.pre_exec(move || {
                    if libc::write(procs.as_raw_fd(), b"0".as_ptr().cast(), 1) == 1 {
                        Ok(())
                    } else {
                        Err(io::Error::last_os_error())
                    }
                });
            }
            Ok(Some(group))
        }
    }

    pub(super) fn kill(&self) {
        #[cfg(target_os = "linux")]
        let _ = fs::write(self.path.join("cgroup.kill"), b"1");
    }
}

#[cfg(target_os = "linux")]
impl Drop for Cgroup {
    fn drop(&mut self) {
        self.kill();
        for _ in 0..10 {
            match fs::remove_dir(&self.path) {
                Err(error) if error.raw_os_error() == Some(libc::EBUSY) => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                _ => break,
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn limit(key: &str, default: u64) -> Result<u64> {
    let Some(value) = std::env::var_os(key) else {
        return Ok(default);
    };
    value
        .to_str()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|&value| value > 0)
        .ok_or_else(|| anyhow::anyhow!("{key} must be a positive integer"))
}
