# DART v0.1.4 · Windows x64

**DSH 0.4.0-rc.1** · [安装与使用 / Installation](https://github.com/chunbo824-tech/DART/blob/v0.1.4/README.md) · [npm](https://www.npmjs.com/package/dsh-dart-manager/v/0.1.4)

## 中文

- 项目配置、历史账本和 Codex 接入集中到「DART 项目管理」。设置页负责初始化、版本及后台健康检查。
- 多项目共用一组 Hook。默认模板在首次有效工具回执后启动两小时任务，支持提交 `progress.md` 和人工审核。
- PostgreSQL 按版本迁移并核对历史，减少首次启动的时间戳冲突。独立健康检查连接避免 Worker 长轮询换连接时的误报。
- 已验证隔离首装、中断恢复、真实桌面首条指令和人工审核。日常服务观测 17 分钟，三轮连接更替，未出现健康重试。真实额度耗尽及到期续接仍待验证。

**安装**　在 DSH 插件页添加 `dsh-dart-manager@0.1.4` 或下载本页的一体化 tgz。启用后打开「设置 → 一键初始化」，选择项目并配置 Codex，手动审核目录和 Hook。仅用于可信单用户 Windows x64 电脑。内置 Bridge 1.2.1 和 Quota 1.6.2。

**升级**　先备份并结算活动任务，移除受管 Hook，停止服务。升级后重启 DSH，初始化并重新接入 Codex。只在确认来源和路径后信任命令。

## English

- DART Projects brings project setup, ledger history and Codex integration together. Plugin settings manage initialization, version and service health.
- Multiple projects share managed hooks. The default template starts a two-hour task after the first qualifying tool result. Submit `progress.md` for human review.
- PostgreSQL migrations advance one version at a time and verify history. A separate health channel avoids false alarms when long-poll connections rotate.
- Isolated installs and recovery, a first desktop task and human review were tested. A 17-minute local observation covered three connection rotations with no health retries. Live quota exhaustion and automatic resumption remain unverified.

**Install**　Add `dsh-dart-manager@0.1.4` in DSH Plugins or use the attached tgz. Enable it, open Settings → Initialize, select a workspace and connect Codex. Review the directory and hooks in Codex. Use a trusted single-user Windows x64 PC. Bridge 1.2.1 and Quota 1.6.2 are bundled.

**Upgrade**　Back up, settle active tasks, remove managed hooks and stop services first. Restart DSH after upgrading, initialize and reconnect Codex. Review the new paths before trusting them.

## SHA-256

`eb3f5c9e442b3e137265e0f6908358ab623005c0ab03e816e6e7dd95ccbab600`

`dsh-dart-manager-0.1.4.tgz`

保留已验证归档的原始字节，包内 README 的“本地候选”指验收时的构建标记。

The archive preserves the exact tested build, including the “Local candidate” heading in its bundled README.
