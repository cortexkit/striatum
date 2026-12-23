use std::{
    ffi::OsString,
    fmt, io,
    process::{ExitStatus, Output, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
    task::JoinHandle,
};

pub(super) struct StartupTrace {
    started: Instant,
    phases: Vec<(&'static str, Duration)>,
}

impl StartupTrace {
    pub(super) fn new() -> Self {
        Self {
            started: Instant::now(),
            phases: Vec::new(),
        }
    }

    pub(super) fn mark(&mut self, phase: &'static str) {
        self.phases.push((phase, self.started.elapsed()));
    }
}

impl fmt::Display for StartupTrace {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(out, "test elapsed: {:?}", self.started.elapsed())?;
        for (phase, elapsed) in &self.phases {
            writeln!(out, "  +{elapsed:?}: {phase}")?;
        }
        Ok(())
    }
}

pub(super) fn trace_child_startup(command: &mut std::process::Command) {
    let mut filter = command
        .get_envs()
        .find_map(|(name, value)| (name == "STRIATUM_LOG").then_some(value).flatten())
        .map_or_else(OsString::new, OsString::from);
    filter.push(",striatum::startup=debug");
    command.env("STRIATUM_LOG", filter);
}

#[derive(Clone)]
pub(super) struct CapturedStderr(Arc<Mutex<Vec<u8>>>);

impl fmt::Display for CapturedStderr {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes = self.0.lock().unwrap();
        writeln!(out, "child stderr ({} bytes captured):", bytes.len())?;
        out.write_str(&String::from_utf8_lossy(&bytes))
    }
}

pub(super) struct RoutingChild {
    child: Child,
    stderr: CapturedStderr,
    reader: JoinHandle<io::Result<()>>,
}

impl RoutingChild {
    pub(super) fn spawn(command: &mut Command) -> io::Result<Self> {
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut pipe = child.stderr.take().expect("piped routing stderr");
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&stderr);
        // Drain from spawn: the module can fill stderr with synchronous startup
        // warnings before it can send a readiness reply.
        let reader = tokio::spawn(async move {
            let mut chunk = [0; 8192];
            loop {
                let count = pipe.read(&mut chunk).await?;
                if count == 0 {
                    return Ok(());
                }
                captured.lock().unwrap().extend_from_slice(&chunk[..count]);
            }
        });
        Ok(Self {
            child,
            stderr: CapturedStderr(stderr),
            reader,
        })
    }

    pub(super) fn stderr(&self) -> CapturedStderr {
        self.stderr.clone()
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) fn id(&self) -> Option<u32> {
        self.child.id()
    }

    pub(super) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait().await
    }

    pub(super) async fn wait_with_output(&mut self) -> io::Result<Output> {
        let status = self.wait().await?;
        (&mut self.reader).await.map_err(io::Error::other)??;
        Ok(Output {
            status,
            stdout: Vec::new(),
            stderr: std::mem::take(&mut *self.stderr.0.lock().unwrap()),
        })
    }
}

impl Drop for RoutingChild {
    fn drop(&mut self) {
        self.reader.abort();
    }
}
