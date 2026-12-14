use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Default Hyper-V Socket Service GUID for hvsync.
pub const DEFAULT_HV_SERVICE_GUID: &str = "7f8e9a2c-4b51-4d3e-9a12-6c8f1e2b3d4a";
pub const DEFAULT_TCP_LISTEN: &str = "0.0.0.0:24719";
pub const DEFAULT_TCP_CONNECT: &str = "127.0.0.1:24719";
/// Protocol version history:
/// - 2: authenticated Hello handshake
/// - 3: baseline path identities and explicit FileAck/PathAck/SyncBarrierAck
/// - 4: reconcile_id and explicit error reporting on ManifestResponse/HashResponse
pub const PROTOCOL_VERSION: u32 = 4;

/// Normalize a Windows path for identity comparison: separators, trailing separators and case
/// must not make the same directory look like a different sync root.
pub fn normalize_path_identity(path: &str) -> String {
    path.trim()
        .replace('/', "\\")
        .trim_end_matches('\\')
        .to_ascii_lowercase()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IgnorePreset {
    Rust,
    Node,
    Python,
    Go,
    Embedded,
    EmbeddedFirmwareAllow,
}

impl IgnorePreset {
    pub fn all() -> &'static [IgnorePreset] {
        &[
            IgnorePreset::Rust,
            IgnorePreset::Node,
            IgnorePreset::Python,
            IgnorePreset::Go,
            IgnorePreset::Embedded,
            IgnorePreset::EmbeddedFirmwareAllow,
        ]
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            IgnorePreset::Rust => "Rust (忽略 target/)",
            IgnorePreset::Node => "Node.js (忽略 node_modules/, dist/, .next/)",
            IgnorePreset::Python => "Python (忽略 .venv/, __pycache__/)",
            IgnorePreset::Go => "Go (忽略 bin/, *.test)",
            IgnorePreset::Embedded => "嵌入式 (忽略 build/, cmake-build-*/, *.o, *.d)",
            IgnorePreset::EmbeddedFirmwareAllow => "嵌入式放行固件 (!build/**/*.bin/.hex/.elf)",
        }
    }

    pub fn patterns(&self) -> &'static [&'static str] {
        match self {
            IgnorePreset::Rust => &["target/"],
            IgnorePreset::Node => &[
                "node_modules/",
                ".next/",
                ".nuxt/",
                ".turbo/",
                ".parcel-cache/",
                "dist/",
            ],
            IgnorePreset::Python => &[
                ".venv/",
                "venv/",
                "__pycache__/",
                ".pytest_cache/",
                ".mypy_cache/",
                ".ruff_cache/",
                "*.pyc",
            ],
            IgnorePreset::Go => &["bin/", "*.test"],
            IgnorePreset::Embedded => &[
                "build/",
                "cmake-build-*/",
                "/Debug/",
                "/Release/",
                ".pio/",
                "*.o",
                "*.d",
                "*.obj",
                "*.lst",
                "*.map",
            ],
            IgnorePreset::EmbeddedFirmwareAllow => &[
                "!build/",
                "!build/**/",
                "!build/**/*.bin",
                "!build/**/*.hex",
                "!build/**/*.elf",
            ],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransportConfig {
    /// Enable Hyper-V Socket (AF_HYPERV) listener/connector.
    #[serde(default = "default_true")]
    pub enable_hyperv: bool,
    /// Hyper-V Socket Service GUID.
    #[serde(default = "default_hv_guid")]
    pub hyperv_service_guid: String,
    /// Enable TCP listener on Host (useful as fallback or local testing).
    #[serde(default = "default_true")]
    pub enable_tcp: bool,
    /// Host TCP bind address (e.g. "0.0.0.0:24719").
    #[serde(default = "default_tcp_listen")]
    pub tcp_listen_addr: String,
    /// Guest TCP fallback connect address (e.g. "192.168.x.1:24719").
    #[serde(default = "default_tcp_connect")]
    pub tcp_connect_addr: String,
    /// Shared secret that authenticates the peer over transports that are not inherently
    /// private. Host and Guest must configure the same value. Empty means:
    /// - Hyper-V Socket connections are accepted (VMBus is isolated to this host's VMs);
    /// - TCP connections from non-loopback addresses are refused on the Host side.
    #[serde(default)]
    pub auth_token: String,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            enable_hyperv: true,
            hyperv_service_guid: default_hv_guid(),
            enable_tcp: true,
            tcp_listen_addr: default_tcp_listen(),
            tcp_connect_addr: default_tcp_connect(),
            auth_token: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileConfig {
    pub id: String,
    pub name: String,
    pub host_path: String,
    pub guest_path: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub presets: Vec<IgnorePreset>,
    #[serde(default)]
    pub custom_ignores: Vec<String>,
    #[serde(default = "default_debounce_ms")]
    pub debounce_ms: u64,
}

impl ProfileConfig {
    pub fn new(
        name: impl Into<String>,
        host_path: impl Into<String>,
        guest_path: impl Into<String>,
    ) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            name: name.into(),
            host_path: host_path.into(),
            guest_path: guest_path.into(),
            enabled: true,
            presets: vec![IgnorePreset::Rust, IgnorePreset::Node, IgnorePreset::Python],
            custom_ignores: Vec::new(),
            debounce_ms: default_debounce_ms(),
        }
    }

    pub fn to_guest_spec(&self) -> GuestProfileSpec {
        GuestProfileSpec {
            id: self.id.clone(),
            name: self.name.clone(),
            guest_path: self.guest_path.clone(),
            path_identity: self.path_identity(),
            enabled: self.enabled,
            presets: self.presets.clone(),
            custom_ignores: self.custom_ignores.clone(),
            debounce_ms: self.debounce_ms,
        }
    }

    /// Stable identity of the host/guest path pair. Any change to either side must reset the
    /// baselines on both ends so the first reconciliation only merges and never infers deletes.
    pub fn path_identity(&self) -> String {
        format!(
            "host={}\nguest={}",
            normalize_path_identity(&self.host_path),
            normalize_path_identity(&self.guest_path)
        )
    }

    /// Check whether host and guest paths differ (relevant for git worktree absolute paths).
    pub fn has_path_mismatch(&self) -> bool {
        let h = self.host_path.trim().replace('/', "\\").to_lowercase();
        let g = self.guest_path.trim().replace('/', "\\").to_lowercase();
        !h.is_empty() && !g.is_empty() && h.trim_end_matches('\\') != g.trim_end_matches('\\')
    }
}

/// Subset of profile configuration pushed from Host to Guest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestProfileSpec {
    pub id: String,
    pub name: String,
    pub guest_path: String,
    /// Host-side identity of the host/guest path pair this profile was configured with.
    pub path_identity: String,
    pub enabled: bool,
    pub presets: Vec<IgnorePreset>,
    pub custom_ignores: Vec<String>,
    pub debounce_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub show_console: bool,
    #[serde(default)]
    pub transport: TransportConfig,
    #[serde(default)]
    pub profiles: Vec<ProfileConfig>,
}

impl AppConfig {
    /// Portable config path: `hvsync.toml` next to the running executable.
    pub fn default_path() -> PathBuf {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                return dir.join("hvsync.toml");
            }
        }
        PathBuf::from("hvsync.toml")
    }

    /// Portable state directory: `state/` next to the running executable.
    pub fn default_state_dir() -> PathBuf {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                return dir.join("hvsync_state");
            }
        }
        PathBuf::from("hvsync_state")
    }

    pub fn load_or_default(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("读取配置文件失败: {}", path.display()))?;
        let cfg: AppConfig = toml::from_str(&text)
            .with_context(|| format!("解析配置文件失败: {}", path.display()))?;
        Ok(cfg)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let text = toml::to_string_pretty(self).context("序列化配置失败")?;
        let tmp = path.with_extension("toml.tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, path).or_else(|_| {
            // Fallback on Windows if rename over existing fails
            let _ = std::fs::remove_file(path);
            std::fs::rename(&tmp, path)
        })?;
        Ok(())
    }
}

fn default_true() -> bool {
    true
}

fn default_hv_guid() -> String {
    DEFAULT_HV_SERVICE_GUID.to_string()
}

fn default_tcp_listen() -> String {
    DEFAULT_TCP_LISTEN.to_string()
}

fn default_tcp_connect() -> String {
    DEFAULT_TCP_CONNECT.to_string()
}

fn default_debounce_ms() -> u64 {
    60
}
