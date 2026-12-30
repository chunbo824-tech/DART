# DART 0.1.5 · Windows x64

DSH 0.4.0-rc.1 / 0.4.0-rc.2 → 插件 → DART 任务与恢复 → 设置 → 一键初始化。校验通过后会启动本地 PostgreSQL 和 Temporal，进入 DART 项目管理。仅用于可信单用户电脑。重启 Windows 后再打开 DSH，已启动的同版本服务会恢复。手动停止服务可关闭恢复。

项目配置 → 选择工作区或粘贴目录 → 创建账本并继续 → 一键配置。请在 Codex 登录，必要时添加同一目录，手动信任 Hook。若不清楚如何操作，可向 DSH 求助使用电脑操作能力协助。已有自定义计划请使用高级导入，外部账本只读。

在项目根目录新开 Codex 会话。首次提示登记会话，首次工具回执启动两小时任务，提交 progress.md 并人工验收。多个项目可并行，同项目其他会话排队。新任务请开新会话。暂停记录不会停止公共 Hook。删除受管账本会先备份，不删除源码。升级前结算活动任务、移除受管 Hook 并停止服务。Bridge 编排与额度交接独立配置。

设置页会比对运行时构建、后台心跳和组件状态。就绪后可前往项目管理。项目配置页的“刷新”同时读取总览和当前账本，保留同一候选的审核意见草稿。执行中会定期更新回执数。

## English

In DSH 0.4.0-rc.1 / 0.4.0-rc.2 open Plugins → DART → Settings → Initialize. Verification starts local PostgreSQL and Temporal and opens DART Projects. Trusted single-user PCs only. After a reboot, opening DSH restores the previously started version. Stop services under Runtime to disable recovery.

Settings checks the runtime build, worker heartbeat and components before offering to open DART Projects. Refresh in Project setup reads both the overview and the selected ledger. Draft comments stay with the same candidate. Receipt counts update periodically during a run.

Choose or paste a workspace → Create ledger and continue → Connect now. Sign in to Codex, add the same directory if needed and trust the hooks. Ask DSH for desktop assistance if needed. Advanced import supports custom plans and read-only external ledgers.

Open a new Codex chat at the project root. The first prompt registers the session. The first tool result starts a two-hour task. Submit progress.md for human review. Projects run independently and other chats in the same project queue. Start new work in a new chat. Deletion backs up managed ledgers and retains source files. Settle tasks, remove managed hooks and stop services before upgrading. Bridge orchestration and quota handoff remain separate.
