# hvsync — Hyper-V Windows 高速工程双向同步工具

专为 **Windows 宿主机 ↔ Hyper-V Windows 虚拟机双 Agent 协作** 打造的绿色单文件高速工程同步工具（Rust + egui）。

## 核心特性

- **双端本地 NTFS 满速编译**：不走 SMB / 虚拟盘，宿主机与 VM 各自读写本地 SSD，彻底避免 Rust `target/`、Node `node_modules/` 等海量小文件导致的编译卡顿和文件锁死。
- **事件最前端 O(1) 过滤 + 固件白名单**：内置 Rust / Node / Python / Go / 嵌入式忽略预设，支持 `.gitignore` 语法规则与 `!` 反向白名单（例如忽略 `build/` 同时放行 `!build/**/*.bin` / `.hex` / `.elf`）。注意：工程根目录下的 `.gitignore` 文件本身会作为普通文件同步，但不会被自动读取为过滤规则，规则来自预设与 GUI/配置中的自定义规则。
- **Hyper-V Socket (`AF_HYPERV`) 零配置直连**：通过 VMBus 共享内存高速直传，无需配置 IP、防火墙，不怕 Hyper-V Default Switch 重启换 IP；同时保留 TCP 通道备选。
- **Git & Worktree 友好**：强制永不同步 `.git/**/*.lock`；短防抖批处理并按安全顺序落盘 `.git/index` / `.git/HEAD`；GUI 内提供双端路径一致性提示。
- **绿色单文件双角色**：同一个 `hvsync.exe`，宿主机双击启动图形界面+托盘，VM 内运行 `hvsync.exe guest` 启动无头后台，配置由宿主机统一热下发。
- **可选的角色专用 exe**：同一次构建还产出 `hvsync-master.exe` / `hvsync-slave.exe` / `hvsync-slave-view-less.exe`，分别对应宿主机 GUI、VM 端只读监视窗、VM 端无界面后台。
- **Agent 交接栅栏命令**：提供 `hvsync.exe wait` 命令，确认本机与对端所有待同步文件已 100% 原子落盘。
- **并发冲突零丢代码**：基于 BLAKE3 轻量三向基线检测冲突，新版胜出并将旧版自动备份为唯一的 `<name>.conflict-<timestamp>[-n]<ext>`（同一秒内多次冲突也不会互相覆盖）；只有收到对端落盘确认（`FileAck`）后，发送端基线才前移。
- **传输安全**：握手阶段校验协议版本；非本机 TCP 连接必须两端配置相同的 `[transport] auth_token`，留空时宿主机拒绝非回环地址的 TCP 入站（Hyper-V Socket 与本机回环测试不受影响）。已存在的会话不会被新连接踢掉。

---

## 快速上手

### 1. 宿主机启动
1. 直接双击运行 `hvsync.exe`（配置文件 `hvsync.toml` 会自动保存在同目录）。
2. 首次使用点击右上角 **「🔑 一键注册 Hyper-V Socket」**（仅需一次 UAC 确认，写入 1 条 HKLM 注册表）。
3. 点击左侧 **「+ 新增」** 配置宿主机目录与虚拟机目录，勾选语言预设，点击 **「💾 保存并热生效」**。

### 2. Hyper-V 虚拟机内启动
将同一个 `hvsync.exe` 拷贝到 Windows 虚拟机内，打开终端运行：

```powershell
# 推荐：Hyper-V Socket 零配置直连（自动拉取宿主机配置并创建目录）
.\hvsync.exe guest

# 或者：使用 TCP 备选连接宿主机
.\hvsync.exe guest --no-hv --tcp <宿主机IP>:24719

# 跨机 TCP 连接需要在双端配置相同的认证令牌（或在此处用 --token 指定）
.\hvsync.exe guest --no-hv --tcp <宿主机IP>:24719 --token <共享令牌>
```

### 安全配置（可选但推荐用于 TCP）
在宿主机（GUI「传输设置」或 `hvsync.toml`）与虚拟机端（`hvsync.toml` 或 `--token`）配置相同的令牌：

```toml
[transport]
auth_token = "请替换为随机长字符串"
```

握手阶段发送的是 `BLAKE3(auth_token || nonce)` 挑战响应，并不传输明文令牌；但当前版本不加密文件与控制消息本身，抓包者仍可能对弱令牌做离线暴力破解，因此请使用足够随机的长令牌，并仅在可信局域网/虚拟交换机中使用。Hyper-V Socket 依赖 VMBus 隔离，默认不强制令牌；Guest 侧配置了 `auth_token` 时会拒绝未启用认证的宿主机。

> 协议版本已升级到 v4（带认证挑战的握手、带路径指纹的同步基线、显式传输确认与带请求标识的防误删对账）：宿主机端与虚拟机端必须使用同一版本的可执行文件，旧版本连接会被握手阶段直接拒绝。
>
> 同步基线与 Host/Guest 路径对绑定：修改任一端的路径后，双端基线会自动重置，下一次对账只做合并、不推断删除；确认映射无误后再恢复日常双向同步。
>
> 升级后，旧版基线文件（不含路径指纹）会在首次启动时自动重置并重建；重建期间同样只合并文件、不执行删除，不会丢失文件。

> 可将 `hvsync.exe guest` 创建快捷方式放入 `shell:startup` 实现虚拟机开机自动静默连接。

### 3. 双 Agent 交替干活 / 常用 CLI

```powershell
# 查看当前连接与各工程同步状态
.\hvsync.exe status
.\hvsync.exe status --role guest

# 在 Agent 交接前执行，确保两端所有改动已 100% 落盘收敛
.\hvsync.exe wait
.\hvsync.exe wait my-rust-project --timeout 15
.\hvsync.exe wait --role guest

# 以无头后台模式运行宿主机引擎
.\hvsync.exe host
```

### 4. 可选：按角色拆分的三个 exe

不想记子命令时，直接用角色专用的 exe。三个文件放在同一目录即可共用 `hvsync.toml` 与 `hvsync_state/`：

| 可执行文件 | 运行位置 | 双击后的行为 |
|---|---|---|
| `hvsync-master.exe` | 宿主机 | 图形管理界面 + 同步引擎（等同 `hvsync.exe`） |
| `hvsync-slave.exe` | VM | 只读监视窗 + 同步引擎 |
| `hvsync-slave-view-less.exe` | VM | 无界面后台同步（等同 `hvsync.exe guest`） |

- **监视窗只读**：工程映射、忽略规则、暂停与对账仍只在宿主机操作，配置始终只有一个写入方。窗口里能看到连接状态、各工程的待同步 / 累计同步 / 冲突数，以及实时动态、系统日志、冲突备份。
- **两个 slave 二选一**：每个角色在同一登录会话内只允许一个同步引擎，重复启动会被拒绝（带界面的启动弹出提示框；`hvsync-slave-view-less.exe` 只向终端输出错误并以非零退出码结束，不会卡住开机自启或脚本）。若 `hvsync-slave-view-less.exe` 已在运行（例如开机自启），再打开 `hvsync-slave.exe` 只会挂接成监视窗，不会重复启动引擎；关闭监视窗也不影响同步。
- **命令行等价**：`hvsync-slave-view-less.exe status` / `wait` 等同 `hvsync.exe status --role guest` / `wait --role guest`；`hvsync-master.exe status` / `wait` / `register-hv` 等同宿主机角色的对应命令。传输参数（`--tcp` / `--no-hv` 等）与 `hvsync.exe guest` 相同。

### 5. `git worktree` 最佳实践
- 若宿主机与 VM 路径完全一致（例如均映射到 `W:\workspace`），`git worktree` 可直接无缝共用；
- 若路径不同，建议在仓库执行一次 `git config worktree.useRelativePaths true`（Git 2.48+），并将 worktree 建在工程内或统一相对目录下。

## 从源码编译

```powershell
cargo test --workspace
cargo build --release
# 产物：
#   target\release\hvsync.exe                   # 单文件全角色
#   target\release\hvsync-master.exe            # 宿主机：图形界面 + 引擎
#   target\release\hvsync-slave.exe             # VM：只读监视窗 + 引擎
#   target\release\hvsync-slave-view-less.exe   # VM：无界面后台
```
