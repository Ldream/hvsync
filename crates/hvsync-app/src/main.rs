#![cfg_attr(windows, windows_subsystem = "windows")]

mod gui;
mod win_helpers;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand, ValueEnum};
use hvsync_core::{ipc_request, run_guest_daemon, start_host_engine};
use hvsync_protocol::hv_socket::{is_service_registered, register_service_guid};
use hvsync_protocol::{AppConfig, IpcRequest, IpcResponse, PeerRole};
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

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

fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

fn main() -> Result<()> {
    // Attach parent console when invoked with CLI arguments (not plain double-click GUI launch)
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    let is_gui_launch = raw_args.is_empty()
        || (raw_args.len() == 1 && raw_args[0].eq_ignore_ascii_case("gui"));
    if !is_gui_launch {
        win_helpers::attach_parent_console_if_needed();
    }

    let cli = Cli::parse();
    let config_path = cli.config.unwrap_or_else(AppConfig::default_path);
    let state_dir = AppConfig::default_state_dir();

    match cli.command.unwrap_or(Commands::Gui) {
        Commands::Gui => {
            let config = AppConfig::load_or_default(&config_path)?;
            if config.show_console {
                win_helpers::set_console_visible(true);
            }
            init_logging();
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let host_runtime = rt.block_on(async {
                start_host_engine(config.clone(), state_dir, true)
            });
            let handle = host_runtime.handle.clone();
            let res = gui::run_gui(config, config_path, handle.clone());
            handle.shutdown();
            let _ = rt.block_on(host_runtime.task);
            res
        }
        Commands::Host => {
            init_logging();
            let config = AppConfig::load_or_default(&config_path)?;
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                let host_runtime = start_host_engine(config, state_dir, true);
                tracing::info!("hvsync Host 无头守护进程运行中，按 Ctrl+C 退出...");
                let _ = tokio::signal::ctrl_c().await;
                host_runtime.handle.shutdown();
                let _ = host_runtime.task.await;
                Ok(())
            })
        }
        Commands::Guest {
            tcp,
            hv_guid,
            no_hv,
            no_tcp,
        } => {
            init_logging();
            let mut config = AppConfig::load_or_default(&config_path)?;
            if let Some(addr) = tcp {
                config.transport.tcp_connect_addr = addr;
            }
            if let Some(guid) = hv_guid {
                config.transport.hyperv_service_guid = guid;
            }
            if no_hv {
                config.transport.enable_hyperv = false;
            }
            if no_tcp {
                config.transport.enable_tcp = false;
            }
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
                let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
                let ctrl = tokio::spawn(async move {
                    let _ = tokio::signal::ctrl_c().await;
                    let _ = stop_tx.send(());
                });
                let r = run_guest_daemon(config, state_dir, true, Some(stop_rx)).await;
                ctrl.abort();
                r
            })
        }
        Commands::Status { role } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                match ipc_request(role.into(), IpcRequest::Status).await? {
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
        Commands::Wait {
            profile,
            timeout,
            role,
        } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                match ipc_request(
                    role.into(),
                    IpcRequest::Wait {
                        profile,
                        timeout_ms: timeout * 1000,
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
        Commands::RegisterHv { guid, direct } => {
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
    }
}
