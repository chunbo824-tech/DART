# DART · Windows x64

新增 DSH 0.4.0-rc.1 支持，保留旧版范围。管理器 0.1.1 内含 DART Core 0.2.0、Bridge 1.2.1（构建 e0933ceb0d7d）和 Quota 1.6.2。

Adds DSH 0.4.0-rc.1 support. The runtime includes DART Core 0.2.0, Bridge 1.2.1 (build e0933ceb0d7d) and Quota 1.6.2. Earlier host ranges are retained.

[English](#english) · [安装包 / Downloads](https://github.com/chunbo824-tech/DART/releases/tag/v0.1.1) · [维护与构建 / Maintenance](https://github.com/chunbo824-tech/DART/blob/main/docs/operations.md)

DART 在 DeepSeek Harness（DSH）中管理 Codex 项目的任务账本。它把指定会话的事件元数据写入本地队列，维护 SQLite 审计记录，按计划收集候选文件的摘要，并从账本导出下一次对话可用的恢复文件。

**v0.1.1 是实验性兼容更新。** 整套安装和长期运行将在发布后验证。请先用独立测试项目。外部历史账本只读导入。无人值守建窗、额度恢复后的自动发信和整体验收未开放。提交候选不等于验收通过。

## 安装

适用范围为 Windows 11 x64、本地磁盘、可信单用户环境。预装并登录 Codex 桌面客户端及 DSH。开发基线为 DSH 0.3.0-rc.5，桌面内置 codex-cli 0.180.0-alpha.5.1。建议预留 3 GB 以上磁盘空间，不需要全局 Python、Node、Git 或 Docker。

1. 在 DSH 的 **插件 → 添加插件** 输入 `dsh-dart-manager@0.1.1`。若注册表尚未同步，下载 [插件 tgz](https://github.com/chunbo824-tech/DART/releases/download/v0.1.1/dsh-dart-manager-0.1.1.tgz)，选择本地文件或填写其绝对路径。启用后进入普通会话的 **DART** 视图。面板右上角可切换中英文。
2. 在 **安装** 页点击 **下载并安装**，确认安装目录和容量。离线时先解压 Release 的 offline.zip，添加其中的管理插件 tgz，在面板填写同目录 `.dartpack` 的完整路径。插件从本地文件读取运行时，DSH 自身的插件安装仍受宿主包管理器设置影响。
3. 管理器验签并部署私有 Python、Node、DART Core、Temporal Server、PostgreSQL 及适配器。在 DSH 插件管理中按面板显示的 plugins 目录分别添加 Bridge 和 Quota 的 tgz。已安装同名 Bridge、Quota 或独立 Advisor 时先核对来源和版本，避免覆盖自定义配置或重复注册。Bridge 的 MCP 与 Quota 的 Hook 由各自面板配置。单独查看 DART 账本无需启用它们。
4. 在 **项目** 页填写项目根目录。新建账本时读取根目录的 `plan.v1.json`，格式见 [示例](https://github.com/chunbo824-tech/DART/blob/main/examples/plan.json)。没有计划时创建示例任务 Review，需要在项目下准备 `progress.md`。导入已有账本时同时填写项目内数据库路径、项目 ID 和计划版本。不导入凭据。
5. **接入 → 预览配置 → 备份并接入**。检查路径，在 Codex 里自行审核 Hook 信任。若 DSH 与 Codex 使用不同的 CODEX_HOME，请停止并统一配置后重试。插件不会代批、修改信任表或重启当前对话。
6. 选择新建账本中的可用任务，填写目标 Codex 线程 ID，确认 **开始两小时任务**。仅支持 `manual` 且期限为 7200 秒的任务。仅匹配该线程和根目录的事件进入队列。查看 **运行 → 校验安装**。可手动同步或启动实验性后台调度。完成工作后在截止时间前提交候选。过期只能结算，不允许将迟到材料补签到原记录。
7. 点击 **导出恢复文件**，核对文件内容后将其路径交给下一次会话。文件可能含项目目标和进度，默认只保存在本机。需要用户判断的审批仍由用户执行。

**运行注意事项**　后台调度须另外确认。数据库使用本地随机密码。Temporal 只监听本机回环，未启用客户端鉴权，仅用于可信个人电脑。Worker 运行截止时间工作流，管理进程按本地账本同步和结算，不执行计划中的任意命令。退出 DSH 后请勿假定后台服务已停止。关闭前在运行页主动停止，确认状态为 stopped。未设置开机自启动。

**移除与恢复**　先处理活动任务、停止调度、移除 DART Hook，再停用运行时并在 DSH 中移除插件。数据保存在 `%LOCALAPPDATA%\DART\Manager`。停用保留版本、账本和备份。回切仅切换已验证程序，不覆盖业务数据。首次发布没有上一版可回切。

## English

DART is a local task ledger and recovery manager for Codex projects in DeepSeek Harness (DSH). It records selected event metadata, tracks two-hour manual tasks, submits file digests as candidates and exports a recovery note from the SQLite event ledger.

**Experimental compatibility update.** Full installation, long-running service behavior and real quota recovery remain unverified. Start with a disposable project. Existing ledgers are read-only. Automatic desktop creation, automatic sending after a quota reset and final acceptance are unavailable. A submitted candidate still requires review.

### Install and use

Use a trusted single-user Windows 11 x64 machine with local storage, at least 3 GB free, and signed-in Codex Desktop and DSH. Development baselines were DSH 0.3.0-rc.5 and bundled codex-cli 0.180.0-alpha.5.1. Python, Node, PostgreSQL and Temporal are packaged privately. No global developer tools are required.

1. In **DSH → Plugins → Add plugin**, enter `dsh-dart-manager@0.1.1` or use the absolute path to the manager tgz from [Releases](https://github.com/chunbo824-tech/DART/releases/tag/v0.1.1). Enable it and open **DART** in a regular conversation. Use the language button at the top right.
2. Choose **Download & install**. For offline use extract the offline ZIP first, install the manager tgz and enter the full local path of the .dartpack. DSH's own package manager may have additional connectivity requirements. Confirm the destination and size.
3. After verification, add the two local companion tgz files from the displayed plugins folder via DSH Plugins. Check for an existing Bridge, Quota or standalone Advisor before installing. Configure Bridge MCP and Quota hooks in their own panels. Ledger inspection is independent of these optional integrations.
4. Open **Projects**. Choose a root with a normalized `plan.v1.json` or use the default Review task with output `progress.md`. For read-only imports specify the database within the project, project ID and plan version.
5. Open **Connect**, preview the target and back up before merging handlers. Review trust in Codex yourself. Both hosts must use the same CODEX_HOME. The plugin does not grant approvals.
6. Select a ready manual task with a 7200-second deadline. Enter its target Codex thread ID and confirm. Only events matching the thread and exact project root are queued. Sync manually or start the optional scheduler under **Runtime**. Submit the candidate before its deadline. Expired attempts cannot be reused.
7. Export RESUME, inspect the private file and pass its path to the next conversation manually. The file may contain project information.

The experimental scheduler runs a deadline workflow, syncs observations and processes due attempts. PostgreSQL uses a local password. Temporal is loopback only without client authentication. Use it only on a trusted single-user machine. Closing DSH does not stop the scheduler. Use **Stop services** and confirm the stopped state. No automatic startup is registered.

To remove, settle active attempts, stop services, remove managed hooks, deactivate the runtime and remove the plugin in DSH. Version files, ledgers and backups remain in `%LOCALAPPDATA%\DART\Manager`. Rollback switches verified programs only. A first installation has no previous version.

## License · 许可

MIT for original DART code. Bundled software retains separate terms. See [third-party notices](https://github.com/chunbo824-tech/DART/blob/main/THIRD-PARTY.md). DART 自有代码采用 MIT，第三方许可单独保留。
