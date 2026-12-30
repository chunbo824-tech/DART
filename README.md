# DART v0.1.5 · Windows x64

[中文](#中文) · [English](#english) · [GitHub Release](https://github.com/chunbo824-tech/DART/releases/tag/v0.1.5) · [npm](https://www.npmjs.com/package/dsh-dart-manager/v/0.1.5)

## 中文

DART 在 DeepSeek Harness（DSH）里管理 Codex 项目的任务账本。你可以查看执行进度，提交成果供人工审核，导出带有当前进度的恢复文件。

**适用环境**　Windows x64、DSH 桌面版 `0.4.0-rc.1 / 0.4.0-rc.2`，以及已登录且支持 Hooks 的 Codex 桌面端。请在可信的单用户电脑上使用，本地 Temporal 回环接口未启用鉴权。

### 首次使用

1. 在 DSH 的「插件」页面通过 npm 添加 `dsh-dart-manager@0.1.5`，或从 GitHub Release 下载安装同名 `.tgz`，然后启用插件。包内已有 Bridge 1.2.1、Quota 1.6.2、Python、Node.js、PostgreSQL 与 Temporal，无需另行构建。
2. 打开「DART 任务与恢复 → 设置 → 一键初始化」。安装校验通过后启动服务。看到 `worker` 就绪后进入「DART 项目管理」。若未自动跳转，使用设置页的「前往 DART 项目管理」。
3. 在「项目配置」中选择工作区或粘贴项目根目录，创建账本，进入「Codex 接入」并选择「一键配置」。如已有兼容的独立 Bridge，入口可能保留原名，可从 DART 设置页进入。
4. 在 Codex 核对项目目录，按提示信任目录，并在「设置 → Hooks」中逐条审核 8 条 DART 命令。目录信任和 Hook 信任需要分别完成。
5. 在相同目录的 Codex 项目内新建对话。默认模板收到首次有效工具回执后启动两小时任务。让 Codex 在根目录写入 `progress.md`，完成后在 DSH 项目页提交候选并进行人工审核。仅有文字回复时，可能还没有可启动任务的工具回执。

试运行时可以向 Codex 发送以下指令。

> 请在项目根目录创建 progress.md，写入当前工作目录和 19 + 23 的计算结果，然后读回核对。

### 升级与限制

- 升级前备份，先结算活动任务，移除受管 DART Hook，并在「运行环境」停止服务。更新插件后如提示界面与后台版本不同，请从应用菜单退出并重新打开 DSH。执行「一键初始化 / 升级」，重新接入 Codex 并审核路径已变的 Hook。
- 多个项目共用一组受管 Hook。不同项目可并行，同一项目的其他会话排队。新任务请使用新对话。关闭 DSH 后服务可以继续运行，手动停止会关闭自动恢复。
- 默认任务按模板收集成果。Bridge 编排、Quota 交接需要单独配置。真实额度耗尽及到期后自动续接仍待验证。

## English

DART manages a task ledger for each Codex project in DeepSeek Harness (DSH). Track work, submit an artifact for human review and export the current recovery context.

**Requirements**　Windows x64, DSH Desktop `0.4.0-rc.1 / 0.4.0-rc.2` and a signed-in Codex desktop app with Hooks support. Use a trusted single-user PC. The local Temporal endpoint uses unauthenticated loopback connections.

### Getting started

1. In DSH Plugins, install `dsh-dart-manager@0.1.5` from npm or select the matching GitHub Release archive. Enable the plugin. It bundles Bridge 1.2.1, Quota 1.6.2, Python, Node.js, PostgreSQL and Temporal.
2. Open **DART → Settings → Initialize**. Once verification completes and the worker is running, DART Projects opens. You can also use **Open DART Projects** in Settings.
3. In **Project setup**, choose or paste the project root, create the ledger and connect Codex. If a compatible standalone Bridge retains its existing sidebar label, use the DART settings shortcut.
4. Confirm the project directory in Codex. Review directory trust and the eight DART commands under **Settings → Hooks** separately.
5. Open a new Codex chat in that project. The first qualifying tool result starts a two-hour task with the default template. Ask Codex to create and read back `progress.md` in the project root. Submit the candidate for human review in DSH. A text-only reply may leave the task idle.

### Upgrading and limits

Back up your data, settle active tasks, remove managed DART hooks and stop services in Runtime before upgrading. If the panel and backend versions differ, quit DSH from its app menu and reopen it. Run **Initialize / upgrade**, reconnect Codex and review the new hook paths.

Projects share one managed hook set. Separate projects can run concurrently. Additional chats in the same project queue. Use a new chat for a new task. Services may keep running after DSH exits. A manual stop disables automatic recovery.

The default template expects a specific deliverable. Configure Bridge orchestration and Quota handoff separately. Live quota exhaustion and automatic resumption after reset remain unverified.

[维护与构建 / Operations](docs/operations.md) · [版本说明 / Release notes](RELEASE.md) · [MIT](LICENSE) · [第三方许可 / Third-party notices](THIRD-PARTY.md)
