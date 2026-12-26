use std::{
    fs::Permissions,
    io,
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::Path,
    process::{Command, Stdio},
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use svod_plugin_protocol::SOCKET_ENV;
use tokio::{
    sync::watch,
    time::{Instant, sleep, timeout},
};
use tonic::transport::{Channel, Endpoint};

use super::{
    HostTask, PluginProcess, SOCKET_NAME,
    host::{HOST_SOCKET_ENV, HOST_SOCKET_NAME},
};

mod resources;
use resources::Cgroup;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessHealth {
    Ready,
    NotReady,
    Unresponsive,
    Exited,
}

pub(super) struct Process {
    child: Mutex<Option<PluginProcess>>,
    group: bool,
    cgroup: Mutex<Option<Cgroup>>,
    reaped: watch::Sender<bool>,
}

impl Process {
    pub(super) fn launch(
        executable: &Path,
        bind_host: impl FnOnce(&Path) -> Result<Option<HostTask>>,
    ) -> Result<Self> {
        let executable = executable
            .canonicalize()
            .context("resolve plugin executable")?;
        let dir = tempfile::Builder::new()
            .prefix("svod-plugin-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in("/tmp")
            .context("create private plugin socket directory")?;
        let host = bind_host(dir.path())?;
        let mut command = Command::new(executable);
        command.env_clear().process_group(0);
        if host.is_some() {
            command.env(HOST_SOCKET_ENV, dir.path().join(HOST_SOCKET_NAME));
        }
        let cgroup = Cgroup::configure(&mut command)?;
        let child = command
            .env(SOCKET_ENV, dir.path().join(SOCKET_NAME))
            .current_dir(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn plugin process")?;
        Ok(Self {
            child: Mutex::new(Some(PluginProcess { child, dir, host })),
            group: true,
            cgroup: Mutex::new(cgroup),
            reaped: watch::Sender::new(false),
        })
    }

    #[cfg(test)]
    pub(super) fn test(child: PluginProcess) -> Self {
        Self {
            child: Mutex::new(Some(child)),
            group: false,
            cgroup: Mutex::new(None),
            reaped: watch::Sender::new(false),
        }
    }

    #[cfg(test)]
    pub(super) fn into_fixture(self) -> Result<Fixture> {
        let child = self
            .child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .context("missing test child")?;
        let cgroup = self
            .cgroup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Ok(Fixture(child, cgroup))
    }

    pub(super) fn exited(&self) -> bool {
        self.child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_none_or(|p| {
                let pid = p.child.id() as libc::id_t;
                // WNOWAIT keeps the group leader PID reserved until its process group is killed.
                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                let rc = unsafe {
                    libc::waitid(
                        libc::P_PID,
                        pid,
                        &mut info,
                        libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                    )
                };
                if rc == 0 {
                    info.si_signo != 0
                } else {
                    io::Error::last_os_error().raw_os_error() != Some(libc::EINTR)
                }
            })
    }

    pub(super) async fn connect(&self) -> Result<Channel> {
        let socket = self
            .child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .context("plugin already stopped")?
            .dir
            .path()
            .join(SOCKET_NAME);
        let endpoint = Endpoint::from_shared(format!("unix://{}", socket.display()))?
            .connect_timeout(Duration::from_millis(250));
        loop {
            ensure!(!self.exited(), "plugin exited before opening its socket");
            if let Ok(channel) = endpoint.connect().await {
                return Ok(channel);
            }
            sleep(Duration::from_millis(20)).await;
        }
    }

    fn signal(&self, child: &PluginProcess, signal: i32) {
        if let Ok(pid) = i32::try_from(child.child.id()) {
            // The unreaped child owns this PID, and managed children own their own group.
            unsafe { libc::kill(if self.group { -pid } else { pid }, signal) };
        }
    }

    pub(super) async fn stop(&self, grace: Duration) -> bool {
        {
            let child = self.child.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(child) = child.as_ref() {
                self.signal(child, libc::SIGTERM);
            }
        }
        let deadline = Instant::now() + grace;
        while !self.exited() && Instant::now() < deadline {
            sleep(
                Duration::from_millis(20).min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
        self.kill();
        let mut reaped = self.reaped.subscribe();
        matches!(
            timeout(Duration::from_secs(1), reaped.wait_for(|done| *done)).await,
            Ok(Ok(_))
        )
    }

    fn kill(&self) {
        let mut current = self.child.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(mut process) = current.take() {
            self.signal(&process, libc::SIGKILL);
            let cgroup = self
                .cgroup
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(group) = &cgroup {
                group.kill();
            }
            drop(process.host.take());
            if matches!(process.child.try_wait(), Ok(Some(_))) && cgroup.is_none() {
                self.reaped.send_replace(true);
                return;
            }
            let reaped = self.reaped.clone();
            let _ = std::thread::Builder::new()
                .name("plugin-reaper".into())
                .spawn(move || {
                    let waited = process.child.wait().is_ok();
                    drop(cgroup);
                    reaped.send_replace(waited);
                });
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(test)]
pub(super) struct Fixture(PluginProcess, Option<Cgroup>);

#[cfg(test)]
impl std::ops::Deref for Fixture {
    type Target = PluginProcess;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
impl std::ops::DerefMut for Fixture {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[cfg(test)]
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self.0.child.kill();
        let _ = self.0.child.wait();
        drop(self.1.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sees_child_exit_and_stops_a_child_that_ignores_term() -> Result<()> {
        let process = |script| -> Result<_> {
            let dir = tempfile::tempdir()?;
            let child = Command::new("/bin/sh")
                .args(["-c", script])
                .current_dir(dir.path())
                .spawn()?;
            Ok(Process::test(PluginProcess {
                child,
                dir,
                host: None,
            }))
        };
        let dead = process("exit 7")?;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !dead.exited() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        let hung = process("trap '' TERM; echo yes > ready; while :; do :; done")?;
        let ready = hung
            .child
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .context("missing test child")?
            .dir
            .path()
            .join("ready");
        tokio::time::timeout(Duration::from_secs(2), async {
            while !ready.exists() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(!hung.exited());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), hung.stop(Duration::from_millis(30)))
                .await?
        );
        assert!(hung.exited());
        Ok(())
    }
}
