# DART 0.1.3 · Windows x64 · 一体化版

仅用于 DSH 0.4.0-rc.1。添加 dsh-dart-manager@0.1.3 或一体化 tgz 并启用，进入 **插件 → DART 任务与恢复 → 设置 → 一键初始化**。确认本机安装后，打开「运行环境」校验文件。无需额外添加 Bridge 或 Quota。普通会话中的 DART 标签用于项目和 Codex 接入。服务启动、Hook 和自动交接需要单独配置。

内置 Bridge 1.2.1（e0933ceb0d7d）及 Quota 1.6.2，复用兼容的独立组件。遇到冲突请先核实已有版本，不要重复启用。管理器和运行时分别版本化，运行时为已签名 0.1.3。升级前请停止服务、移除受管 Hook 并处理活动任务。卸载前请先在设置中停用运行时。账本、备份和独立组件将保留。

## English

Integrated build for DSH 0.4.0-rc.1. Add and enable dsh-dart-manager@0.1.3 or the integrated tgz, then open **Plugins → DART · Tasks & recovery → Settings → Initialize**. Confirm and verify under Runtime. The conversation tab manages projects and Codex integration. Starting services and connecting hooks are separate actions.

Includes Bridge 1.2.1 (e0933ceb0d7d), Quota 1.6.2 and signed runtime 0.1.3. Compatible external plugins are reused. Resolve conflicts before setup. Stop services, remove managed hooks and settle active tasks before upgrading or deactivating. Deactivate before removing the bundle. Ledgers, backups and independent plugins are retained.


### 0.1.3 更新 / Changes

新增 Temporal 健康检查自动恢复、人工批准与驳回、确认卡自动定位及插件版本检查。修复计划升级后有效人工验收的复核。若提示版本不一致，请从应用菜单退出 DSH 并重新打开。真实额度耗尽与到期续接仍待实测。

Adds Temporal health recovery, manual approval and rejection, confirmation scrolling and plugin compatibility checks. Preserves valid manual reviews across plan upgrades. Quit and reopen DSH if a version mismatch appears. Live quota exhaustion and resumption remain unverified.
