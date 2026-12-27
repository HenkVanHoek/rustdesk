use hbb_common::{
    bail,
    config::PeerConfig,
    log,
    tokio::{
        io::AsyncReadExt,
        process::{ChildStderr, Command as TokioCommand},
        time::timeout as tokio_timeout,
    },
    ResultType,
};
use std::{
    collections::HashMap,
    process::{Command as StdCommand, Stdio},
    thread,
    time::{Duration, Instant},
};

pub const OPTION_PRE_CONNECT_SCRIPT: &str = "pre_connect_script";
pub const OPTION_POST_DISCONNECT_SCRIPT: &str = "post_disconnect_script";
pub const OPTION_SCRIPT_TIMEOUT: &str = "script_timeout";
pub const OPTION_DISCONNECT_SCRIPT_MODE: &str = "disconnect_script_mode";
pub const DEFAULT_SCRIPT_TIMEOUT_SECS: u64 = 30;
pub const MAX_SCRIPT_TIMEOUT_SECS: u64 = 300;

const POST_DISCONNECT_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectScriptMode {
    Connected,
    Started,
    Always,
}

impl DisconnectScriptMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "started" => Self::Started,
            "always" => Self::Always,
            _ => Self::Connected,
        }
    }

    pub fn should_run(self, connected: bool, startup_ran: bool) -> bool {
        match self {
            Self::Connected => connected,
            Self::Started => connected || startup_ran,
            Self::Always => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerScriptsConfig {
    pub pre_connect: String,
    pub post_disconnect: String,
    pub timeout: Duration,
    pub disconnect_mode: DisconnectScriptMode,
}

impl PeerScriptsConfig {
    pub fn from_options(options: &HashMap<String, String>) -> Self {
        let pre_connect = options
            .get(OPTION_PRE_CONNECT_SCRIPT)
            .map(|s| s.trim().to_owned())
            .unwrap_or_default();
        let post_disconnect = options
            .get(OPTION_POST_DISCONNECT_SCRIPT)
            .map(|s| s.trim().to_owned())
            .unwrap_or_default();
        let timeout_secs = options
            .get(OPTION_SCRIPT_TIMEOUT)
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_SCRIPT_TIMEOUT_SECS)
            .clamp(1, MAX_SCRIPT_TIMEOUT_SECS);
        let disconnect_mode = options
            .get(OPTION_DISCONNECT_SCRIPT_MODE)
            .map(|s| DisconnectScriptMode::parse(s))
            .unwrap_or(DisconnectScriptMode::Connected);

        Self {
            pre_connect,
            post_disconnect,
            timeout: Duration::from_secs(timeout_secs),
            disconnect_mode,
        }
    }

    pub fn load(id: &str) -> Self {
        let cfg = PeerConfig::load(id);
        Self::from_options(&cfg.options)
    }

    pub fn should_run_post_disconnect(&self, connected: bool, startup_ran: bool) -> bool {
        !self.post_disconnect.is_empty()
            && self.disconnect_mode.should_run(connected, startup_ran)
    }
}

fn build_tokio_command(command: &str, peer_id: &str, hook: &str) -> TokioCommand {
    #[cfg(windows)]
    let mut cmd = {
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        let mut c = TokioCommand::new("cmd");
        c.arg("/C").arg(command).creation_flags(CREATE_NO_WINDOW);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = TokioCommand::new("sh");
        c.arg("-c").arg(command);
        c
    };
    cmd.stdin(Stdio::null())
        .stderr(Stdio::piped())
        .env("RUSTDESK_PEER_ID", peer_id)
        .env("RUSTDESK_HOOK", hook)
        .kill_on_drop(true);
    cmd
}

async fn read_stderr_snippet(stderr: Option<ChildStderr>) -> String {
    let Some(mut err) = stderr else {
        return String::new();
    };
    let mut buf = [0u8; 512];
    let n = match tokio_timeout(Duration::from_millis(100), err.read(&mut buf)).await {
        Ok(Ok(n)) => n,
        _ => return String::new(),
    };
    if n == 0 {
        return String::new();
    }
    String::from_utf8_lossy(&buf[..n])
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(|line| line.chars().take(200).collect())
        .unwrap_or_default()
}

fn build_std_command(command: &str, peer_id: &str, hook: &str) -> StdCommand {
    #[cfg(windows)]
    let mut cmd = {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        let mut c = StdCommand::new("cmd");
        c.arg("/C").arg(command).creation_flags(CREATE_NO_WINDOW);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = StdCommand::new("sh");
        c.arg("-c").arg(command);
        c
    };
    cmd.stdin(Stdio::null())
        .env("RUSTDESK_PEER_ID", peer_id)
        .env("RUSTDESK_HOOK", hook);
    cmd
}

pub async fn run_pre_connect(command: &str, peer_id: &str, timeout: Duration) -> ResultType<()> {
    log::info!("Running pre-connect script for {peer_id}");
    let mut child = match build_tokio_command(command, peer_id, "pre_connect").spawn() {
        Ok(child) => child,
        Err(err) => bail!("Failed to start startup script: {err}"),
    };
    let stderr = child.stderr.take();
    match tokio_timeout(timeout, child.wait()).await {
        Ok(Ok(status)) if status.success() => {
            log::info!("Pre-connect script succeeded for {peer_id}");
            Ok(())
        }
        Ok(Ok(status)) => {
            let detail = read_stderr_snippet(stderr).await;
            if detail.is_empty() {
                bail!("Startup script failed ({status})")
            } else {
                bail!("Startup script failed ({status}): {detail}")
            }
        }
        Ok(Err(err)) => {
            bail!("Startup script error: {err}")
        }
        Err(_) => {
            let _ = child.kill().await;
            bail!("Startup script timed out after {}s", timeout.as_secs())
        }
    }
}

pub fn spawn_post_disconnect(command: String, peer_id: String, timeout: Duration) {
    thread::spawn(move || {
        log::info!("Running post-disconnect script for {peer_id}");
        let mut child = match build_std_command(&command, &peer_id, "post_disconnect").spawn() {
            Ok(child) => child,
            Err(err) => {
                log::warn!("Failed to start disconnect script for {peer_id}: {err}");
                return;
            }
        };
        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    if status.success() {
                        log::info!("Post-disconnect script succeeded for {peer_id}");
                    } else {
                        log::warn!("Post-disconnect script failed for {peer_id}: {status}");
                    }
                    return;
                }
                Ok(None) => {
                    if Instant::now() >= deadline {
                        log::warn!(
                            "Post-disconnect script timed out for {peer_id} after {}s",
                            timeout.as_secs()
                        );
                        let _ = child.kill();
                        let _ = child.wait();
                        return;
                    }
                    thread::sleep(POST_DISCONNECT_POLL_INTERVAL);
                }
                Err(err) => {
                    log::warn!("Post-disconnect script error for {peer_id}: {err}");
                    return;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use hbb_common::tokio;

    #[test]
    fn parses_options_and_clamps_timeout() {
        let opts = HashMap::new();
        let cfg = PeerScriptsConfig::from_options(&opts);
        assert!(cfg.pre_connect.is_empty());
        assert!(cfg.post_disconnect.is_empty());
        assert_eq!(cfg.timeout, Duration::from_secs(DEFAULT_SCRIPT_TIMEOUT_SECS));
        assert_eq!(cfg.disconnect_mode, DisconnectScriptMode::Connected);

        let opts = HashMap::from([
            (OPTION_PRE_CONNECT_SCRIPT.to_owned(), "  echo hi  ".to_owned()),
            (OPTION_POST_DISCONNECT_SCRIPT.to_owned(), "  echo bye ".to_owned()),
            (OPTION_SCRIPT_TIMEOUT.to_owned(), "0".to_owned()),
            (OPTION_DISCONNECT_SCRIPT_MODE.to_owned(), "STARTED".to_owned()),
        ]);
        let cfg = PeerScriptsConfig::from_options(&opts);
        assert_eq!(cfg.pre_connect, "echo hi");
        assert_eq!(cfg.post_disconnect, "echo bye");
        assert_eq!(cfg.timeout, Duration::from_secs(1));
        assert_eq!(cfg.disconnect_mode, DisconnectScriptMode::Started);

        let opts = HashMap::from([
            (OPTION_SCRIPT_TIMEOUT.to_owned(), "9999".to_owned()),
            (OPTION_DISCONNECT_SCRIPT_MODE.to_owned(), "always".to_owned()),
        ]);
        let cfg = PeerScriptsConfig::from_options(&opts);
        assert_eq!(cfg.timeout, Duration::from_secs(MAX_SCRIPT_TIMEOUT_SECS));
        assert_eq!(cfg.disconnect_mode, DisconnectScriptMode::Always);

        let opts = HashMap::from([(OPTION_SCRIPT_TIMEOUT.to_owned(), "invalid".to_owned())]);
        let cfg = PeerScriptsConfig::from_options(&opts);
        assert_eq!(cfg.timeout, Duration::from_secs(DEFAULT_SCRIPT_TIMEOUT_SECS));
    }

    #[test]
    fn disconnect_mode_conditions() {
        assert!(!DisconnectScriptMode::Connected.should_run(false, false));
        assert!(!DisconnectScriptMode::Connected.should_run(false, true));
        assert!(DisconnectScriptMode::Connected.should_run(true, false));
        assert!(DisconnectScriptMode::Connected.should_run(true, true));

        assert!(!DisconnectScriptMode::Started.should_run(false, false));
        assert!(DisconnectScriptMode::Started.should_run(false, true));
        assert!(DisconnectScriptMode::Started.should_run(true, false));
        assert!(DisconnectScriptMode::Started.should_run(true, true));

        assert!(DisconnectScriptMode::Always.should_run(false, false));
        assert!(DisconnectScriptMode::Always.should_run(false, true));
        assert!(DisconnectScriptMode::Always.should_run(true, false));
        assert!(DisconnectScriptMode::Always.should_run(true, true));
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn runs_pre_connect_success_and_env() {
        let out_path = std::env::temp_dir().join(format!(
            "rustdesk_peer_scripts_test_{}_{}.txt",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        let cmd = format!(
            "printf '%s|%s' \"$RUSTDESK_PEER_ID\" \"$RUSTDESK_HOOK\" > '{}'",
            out_path.display()
        );
        let res = run_pre_connect(&cmd, "192.168.178.72", Duration::from_secs(5)).await;
        assert!(res.is_ok(), "unexpected error: {res:?}");
        let content = std::fs::read_to_string(&out_path).unwrap();
        let _ = std::fs::remove_file(&out_path);
        assert_eq!(content, "192.168.178.72|pre_connect");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn runs_pre_connect_nonzero_error() {
        let res = run_pre_connect("echo 'permission denied' >&2; exit 7", "peer1", Duration::from_secs(5)).await;
        assert!(res.is_err());
        let msg = res.unwrap_err().to_string();
        assert!(msg.contains("Startup script failed"), "unexpected msg: {msg}");
        assert!(msg.contains("permission denied"), "unexpected msg: {msg}");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn runs_pre_connect_timeout() {
        let started = Instant::now();
        let res = run_pre_connect("sleep 5", "peer1", Duration::from_millis(150)).await;
        assert!(res.is_err());
        assert!(res.unwrap_err().to_string().contains("timed out"));
        assert!(started.elapsed() < Duration::from_secs(3));
    }
}
