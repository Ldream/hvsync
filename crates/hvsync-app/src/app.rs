//! Command-line surface and launch paths, shared by `hvsync.exe` and the role-specific executables.

use crate::{gui, viewer, win_helpers};
use anyhow::{anyhow, bail, Result};
use clap::{Args, Parser, Subcommand, ValueEnum};
use hvsync_core::{
    acquire_single_instance, ipc_request, run_guest_daemon, start_guest_engine, start_host_engine,
    EngineSnapshot,
};
use hvsync_protocol::hv_socket::{is_service_registered, register_service_guid};
use hvsync_protocol::{AppConfig, IpcRequest, IpcResponse, PeerRole};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tracing_subscriber::EnvFilter;

fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

// ---------------------------------------------------------------------------
// All-in-one `hvsync.exe`
// ---------------------------------------------------------------------------

#[derive(Parser, Debug)]
#[command(
    name = "hvsync",
    version,
    about = "Hyper-V Windows 宿主机 ↔ 虚拟机高速工程双向同步工具（专为双 Agent 协作打造）"
)]
struct Cli {
    /// 指定配置文件路径（默认同目录 hvsync.toml）
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RoleArg {
    Host,
    Guest,
}

impl From<RoleArg> for PeerRole {
    fn from(r: RoleArg) -> Self {
        match r {
            RoleArg::Host => PeerRole::Host,
            RoleArg::Guest => PeerRole::Guest,
        }
    }
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// 启动宿主机图形管理界面 + 后台同步引擎（默认，双击直接运行）
    Gui,
    /// 以无头后台模式运行宿主机同步引擎
    Host,
    /// 在 Hyper-V 虚拟机内运行无头 Guest 同步客户端
    Guest {
        #[command(flatten)]
        transport: GuestTransportArgs,
    },
    /// 查询本机正在运行的 hvsync 状态
    Status {
        #[arg(long, value_enum, default_value = "host")]
        role: RoleArg,
    },
    /// 阻塞等待直到本机与对端全部同步落盘完成（推荐在双 Agent 交接前调用）
    Wait {
        /// 可选：只等待指定工程名或 ID
        profile: Option<String>,
        /// 超时时间（秒）
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        #[arg(long, value_enum, default_value = "host")]
        role: RoleArg,
    },
    /// 在宿主机注册 Hyper-V Socket Service GUID（仅需执行一次，自动请求管理员权限）
    RegisterHv {
        #[arg(long)]
        guid: Option<String>,
        /// 直接写入当前进程权限下的注册表（内部提权后使用）
        #[arg(long, hide = true)]
        direct: bool,
    },
}

/// `hvsync.exe`: every role behind subcommands; a bare double-click starts the Host GUI.
pub fn run_all_in_one() -> Result<()> {
    // Attach parent console when invoked with CLI arguments (not plain double-click GUI launch)
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    let is_gui_launch =
        raw_args.is_empty() || (raw_args.len() == 1 && raw_args[0].eq_ignore_ascii_case("gui"));
    if !is_gui_launch {
        win_helpers::attach_parent_console_if_needed();
    }

    let cli = Cli::parse();
    let config_path = cli.config.unwrap_or_else(AppConfig::default_path);

    match cli.command.unwrap_or(Commands::Gui) {
        Commands::Gui => report_window_launch_failure(true, run_host_gui(config_path)),
        Commands::Host => run_host_headless(config_path),
        Commands::Guest { transport } => run_guest_headless(config_path, transport),
        Commands::Status { role } => cmd_status(role.into()),
        Commands::Wait {
            profile,
            timeout,
            role,
        } => cmd_wait(role.into(), profile, timeout),
        Commands::RegisterHv { guid, direct } => cmd_register_hv(config_path, guid, direct),
    }
}

// ---------------------------------------------------------------------------
// `hvsync-master.exe` (Host)
// ---------------------------------------------------------------------------

#[derive(Parser, Debug)]
#[command(
    name = "hvsync-master",
    version,
    about = "hvsync 宿主机端：图形管理界面 + 同步引擎（双击直接运行）"
)]
struct MasterCli {
    /// 指定配置文件路径（默认同目录 hvsync.toml）
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<MasterCommand>,
}

#[derive(Subcommand, Debug)]
enum MasterCommand {
    /// 查询本机正在运行的 hvsync 宿主机引擎状态
    Status,
    /// 阻塞等待直到本机与虚拟机全部同步落盘完成（推荐在双 Agent 交接前调用）
    Wait {
        /// 可选：只等待指定工程名或 ID
        profile: Option<String>,
        /// 超时时间（秒）
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },
    /// 注册 Hyper-V Socket Service GUID（仅需执行一次，自动请求管理员权限）
    RegisterHv {
        #[arg(long)]
        guid: Option<String>,
        /// 直接写入当前进程权限下的注册表（内部提权后使用）
        #[arg(long, hide = true)]
        direct: bool,
    },
}

/// `hvsync-master.exe`: Host GUI by default, plus the Host-role CLI helpers.
pub fn run_master() -> Result<()> {
    let is_gui_launch = std::env::args().nth(1).is_none();
    if !is_gui_launch {
        win_helpers::attach_parent_console_if_needed();
    }

    let cli = MasterCli::parse();
    let config_path = cli.config.unwrap_or_else(AppConfig::default_path);
    let is_window_launch = cli.command.is_none();

    let res = match cli.command {
        None => run_host_gui(config_path),
        Some(MasterCommand::Status) => cmd_status(PeerRole::Host),
        Some(MasterCommand::Wait { profile, timeout }) => {
            cmd_wait(PeerRole::Host, profile, timeout)
        }
        Some(MasterCommand::RegisterHv { guid, direct }) => {
            cmd_register_hv(config_path, guid, direct)
        }
    };
    report_window_launch_failure(is_window_launch, res)
}

// ---------------------------------------------------------------------------
// `hvsync-slave.exe` / `hvsync-slave-view-less.exe` (Guest)
// ---------------------------------------------------------------------------

/// Guest-side transport overrides. Only applied when this process is the one starting the engine.
#[derive(Args, Debug, Clone)]
struct GuestTransportArgs {
    /// 覆盖 TCP 回退连接地址（例如 192.168.137.1:24719）
    #[arg(long)]
    tcp: Option<String>,
    /// 覆盖 Hyper-V Socket Service GUID
    #[arg(long)]
    hv_guid: Option<String>,
    /// 禁用 Hyper-V Socket，仅使用 TCP
    #[arg(long)]
    no_hv: bool,
    /// 禁用 TCP 回退，仅使用 Hyper-V Socket
    #[arg(long)]
    no_tcp: bool,
    /// 共享认证令牌，需与宿主机 [transport] auth_token 一致（跨机 TCP 连接必需）
    #[arg(long)]
    token: Option<String>,
}

impl GuestTransportArgs {
    fn apply_to(&self, config: &mut AppConfig) {
        if let Some(addr) = &self.tcp {
            config.transport.tcp_connect_addr = addr.clone();
        }
        if let Some(guid) = &self.hv_guid {
            config.transport.hyperv_service_guid = guid.clone();
        }
        if self.no_hv {
            config.transport.enable_hyperv = false;
        }
        if self.no_tcp {
            config.transport.enable_tcp = false;
        }
        if let Some(token) = &self.token {
            config.transport.auth_token = token.clone();
        }
    }
}

#[derive(Subcommand, Debug)]
enum SlaveCommand {
    /// 查询本机正在运行的 hvsync 虚拟机端引擎状态
    Status,
    /// 阻塞等待直到本机与宿主机全部同步落盘完成（推荐在双 Agent 交接前调用）
    Wait {
        /// 可选：只等待指定工程名或 ID
        profile: Option<String>,
        /// 超时时间（秒）
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },
}

#[derive(Parser, Debug)]
#[command(
    name = "hvsync-slave",
    version,
    about = "hvsync 虚拟机端：只读监视窗 + 同步引擎（双击直接运行）",
    after_help = "若后台同步（hvsync-slave-view-less）已在运行，本程序只挂接为监视窗，\
                  不会重复启动同步引擎，此时传输参数不生效。"
)]
struct SlaveCli {
    /// 指定配置文件路径（默认同目录 hvsync.toml）
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    #[command(flatten)]
    transport: GuestTransportArgs,

    #[command(subcommand)]
    command: Option<SlaveCommand>,
}

#[derive(Parser, Debug)]
#[command(
    name = "hvsync-slave-view-less",
    version,
    about = "hvsync 虚拟机端：无界面后台同步进程（适合开机自启 / 纯 Agent 虚拟机）"
)]
struct SlaveViewLessCli {
    /// 指定配置文件路径（默认同目录 hvsync.toml）
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    #[command(flatten)]
    transport: GuestTransportArgs,

    #[command(subcommand)]
    command: Option<SlaveCommand>,
}

/// `hvsync-slave.exe`: Guest monitor window by default, plus the Guest-role CLI helpers.
pub fn run_slave() -> Result<()> {
    let is_gui_launch = std::env::args().nth(1).is_none();
    if !is_gui_launch {
        win_helpers::attach_parent_console_if_needed();
    }

    let cli = SlaveCli::parse();
    let config_path = cli.config.unwrap_or_else(AppConfig::default_path);
    let is_window_launch = cli.command.is_none();

    let res = match cli.command {
        None => run_guest_view(config_path, cli.transport),
        Some(SlaveCommand::Status) => cmd_status(PeerRole::Guest),
        Some(SlaveCommand::Wait { profile, timeout }) => {
            cmd_wait(PeerRole::Guest, profile, timeout)
        }
    };
    report_window_launch_failure(is_window_launch, res)
}

/// `hvsync-slave-view-less.exe`: headless Guest daemon by default, plus the Guest-role CLI helpers.
pub fn run_slave_view_less() -> Result<()> {
    // This is a GUI-subsystem executable: cmd and PowerShell return to the prompt immediately for
    // it, so the daemon effectively runs in the background there and its Ctrl+C is the console's.
    // Attaching the parent console still routes its logs to that terminal; it is a no-op when
    // launched from Explorer or the Startup folder.
    win_helpers::attach_parent_console_if_needed();

    let cli = SlaveViewLessCli::parse();
    let config_path = cli.config.unwrap_or_else(AppConfig::default_path);

    match cli.command {
        // No dialog on failure: this one is started from the Startup folder and by scripts, which
        // must not be parked on a modal box. The error reaches stderr when a console is attached
        // and the exit code always.
        None => run_guest_headless(config_path, cli.transport),
        Some(SlaveCommand::Status) => cmd_status(PeerRole::Guest),
        Some(SlaveCommand::Wait { profile, timeout }) => {
            cmd_wait(PeerRole::Guest, profile, timeout)
        }
    }
}

// ---------------------------------------------------------------------------
// Launch paths
// ---------------------------------------------------------------------------

/// Host GUI owning the engine (`hvsync.exe` default, `hvsync-master.exe`).
fn run_host_gui(config_path: PathBuf) -> Result<()> {
    let _instance = acquire_single_instance(PeerRole::Host)?;
    let config = AppConfig::load_or_default(&config_path)?;
    if config.show_console {
        win_helpers::set_console_visible(true);
    }
    init_logging();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let engine = rt.block_on(async {
        start_host_engine(config.clone(), AppConfig::default_state_dir(), true)
    });
    let res = gui::run_gui(config, config_path, engine.handle.clone());
    engine.handle.shutdown();
    let _ = rt.block_on(engine.task);
    res
}

/// Host headless engine (`hvsync.exe host`).
fn run_host_headless(config_path: PathBuf) -> Result<()> {
    init_logging();
    let _instance = acquire_single_instance(PeerRole::Host)?;
    let config = AppConfig::load_or_default(&config_path)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let engine = start_host_engine(config, AppConfig::default_state_dir(), true);
        tracing::info!("hvsync Host 无头守护进程运行中，按 Ctrl+C 退出...");
        let _ = tokio::signal::ctrl_c().await;
        engine.handle.shutdown();
        let _ = engine.task.await;
        Ok(())
    })
}

/// Guest headless daemon (`hvsync.exe guest`, `hvsync-slave-view-less.exe`).
fn run_guest_headless(config_path: PathBuf, transport: GuestTransportArgs) -> Result<()> {
    init_logging();
    let _instance = acquire_single_instance(PeerRole::Guest)?;
    let mut config = AppConfig::load_or_default(&config_path)?;
    transport.apply_to(&mut config);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        tracing::info!(
            "hvsync Guest 无头同步端启动 (Hyper-V={}, TCP={}:{})",
            config.transport.enable_hyperv,
            config.transport.enable_tcp,
            config.transport.tcp_connect_addr
        );
        // True for every executable here: they are all built with the Windows GUI subsystem.
        tracing::info!("在终端中运行时提示符会立即返回；按 Ctrl+C 或关闭该终端窗口可停止同步");
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let ctrl = tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = stop_tx.send(());
        });
        let r = run_guest_daemon(config, AppConfig::default_state_dir(), true, Some(stop_rx)).await;
        ctrl.abort();
        r
    })
}

/// Guest monitor window (`hvsync-slave.exe`): attach to a running daemon, or own the engine.
fn run_guest_view(config_path: PathBuf, transport: GuestTransportArgs) -> Result<()> {
    init_logging();
    // A running daemon answers the snapshot request, so one probe doubles as the attach check
    // and the first frame's data.
    if let Some(snapshot) = probe_guest_snapshot_within(viewer::POLL_TIMEOUT) {
        tracing::info!("后台同步已在运行，以只读监视窗挂接");
        return viewer::run_attached_viewer(snapshot);
    }

    let _instance = match acquire_single_instance(PeerRole::Guest) {
        Ok(guard) => guard,
        // Lost a start-up race: another process is bringing the Guest engine up right now.
        Err(_) => {
            return match wait_for_guest_snapshot() {
                Some(snapshot) => viewer::run_attached_viewer(snapshot),
                None => Err(anyhow!(
                    "另一个虚拟机端同步进程已在运行，但它没有响应本地 IPC"
                )),
            };
        }
    };

    let mut config = AppConfig::load_or_default(&config_path)?;
    transport.apply_to(&mut config);
    tracing::info!(
        "hvsync Guest 同步端启动 (Hyper-V={}, TCP={}:{})",
        config.transport.enable_hyperv,
        config.transport.enable_tcp,
        config.transport.tcp_connect_addr
    );
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let engine =
        rt.block_on(async { start_guest_engine(config, AppConfig::default_state_dir(), true) });
    let res = viewer::run_local_viewer(engine.handle.clone());
    engine.handle.shutdown();
    let _ = rt.block_on(engine.task);
    res
}

/// Ask the running Guest engine for a snapshot; `None` when no engine answers within `timeout`.
fn probe_guest_snapshot_within(timeout: Duration) -> Option<EngineSnapshot> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    rt.block_on(async {
        match tokio::time::timeout(timeout, ipc_request(PeerRole::Guest, IpcRequest::Snapshot))
            .await
        {
            Ok(Ok(IpcResponse::Snapshot(snap))) => Some(*snap),
            _ => None,
        }
    })
}

/// Give an engine that is still starting up a moment to come online.
fn wait_for_guest_snapshot() -> Option<EngineSnapshot> {
    // Probes are cut short at what is left of the budget, so a hung engine that accepts the pipe
    // but never answers cannot stretch the wait either.
    let deadline = Instant::now() + Duration::from_secs(3);
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        if let Some(snapshot) = probe_guest_snapshot_within(remaining.min(viewer::POLL_TIMEOUT)) {
            return Some(snapshot);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    None
}

// ---------------------------------------------------------------------------
// One-shot CLI commands
// ---------------------------------------------------------------------------

fn cmd_status(role: PeerRole) -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        match ipc_request(role, IpcRequest::Status).await? {
            IpcResponse::Status {
                role,
                connected,
                transport_label,
                peer_name,
                profiles,
            } => {
                println!(
                    "角色: {:?} | 连接: {} ({}) | 对端: {}",
                    role,
                    if connected { "已连接" } else { "未连接" },
                    transport_label,
                    peer_name.unwrap_or_else(|| "-".into())
                );
                if profiles.is_empty() {
                    println!("  (暂无已配置工程映射)");
                }
                for p in profiles {
                    println!(
                        "  - [{}] {} | 待同步: {} | 累计同步: {} 文件 ({} B) | 冲突: {}",
                        p.name,
                        p.state,
                        p.pending_events,
                        p.files_synced,
                        p.bytes_synced,
                        p.conflicts
                    );
                }
                Ok(())
            }
            IpcResponse::Error { message } => bail!("{}", message),
            _ => bail!("收到未知 IPC 响应"),
        }
    })
}

fn cmd_wait(role: PeerRole, profile: Option<String>, timeout: u64) -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        match ipc_request(
            role,
            IpcRequest::Wait {
                profile,
                timeout_ms: timeout.saturating_mul(1000),
            },
        )
        .await?
        {
            IpcResponse::WaitOk { elapsed_ms } => {
                println!("OK: 两端同步已完全收敛 (耗时 {} ms)", elapsed_ms);
                Ok(())
            }
            IpcResponse::Error { message } => bail!("同步等待失败: {}", message),
            _ => bail!("收到未知 IPC 响应"),
        }
    })
}

/// Also invoked elevated with `--direct` by `win_helpers::elevate_register_hv`, so every Host-side
/// executable must keep this subcommand.
fn cmd_register_hv(config_path: PathBuf, guid: Option<String>, direct: bool) -> Result<()> {
    let config = AppConfig::load_or_default(&config_path)?;
    let target_guid = guid.unwrap_or(config.transport.hyperv_service_guid);
    if is_service_registered(&target_guid) {
        println!("Hyper-V Socket Service GUID 已注册: {}", target_guid);
        return Ok(());
    }
    match register_service_guid(&target_guid, "hvsync Fast Folder Sync") {
        Ok(()) => {
            println!("成功注册 Hyper-V Socket Service GUID: {}", target_guid);
            Ok(())
        }
        Err(_) if !direct => {
            println!("需要管理员权限写入注册表，正在拉起 UAC 确认...");
            win_helpers::elevate_register_hv(&target_guid)?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// A window launch has no console to print to, so surface fatal errors in a message box instead.
/// Not for the headless daemon: scripts and the Startup folder start it unattended, and a modal
/// box would keep the failed process alive until someone clicks it away.
fn report_window_launch_failure(is_window_launch: bool, res: Result<()>) -> Result<()> {
    if let (true, Err(e)) = (is_window_launch, &res) {
        win_helpers::show_error_dialog("hvsync 启动失败", &format!("{:#}", e));
    }
    res
}
