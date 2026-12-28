# Operations · 维护与构建

## 操作边界

1. 运行目录是当前用户的 `%LOCALAPPDATA%\DART\Manager`。versions 保存解包的程序，cache 保存已签名清单对应的归档。current.json 记录当前和上一个可用版本。state 是事务、回执和心跳，config 记录项目身份及 Hook 归属。data 保存新账本，spool 保存各次任务的元数据，handoffs 保存导出的背景文件。backups 保存 Hook 原件及账本快照。temporal 有独立数据库及本地机密，禁止上传到仓库或诊断工单。
2. 真实项目必须先核对绑定的目录、账本文件标识、项目 ID 和计划版本。仅导入项目根下的已验证账本。未声明来源的同名 Hook、不兼容字段、目录重定向或用户编辑冲突都会停止配置。不要直接删除原有 Hook。停用运行时前先在管理器中移除 DART 处理器。
3. 本版的手动任务支持根目录精确匹配，用户填写 Codex 线程 ID。收集事件类型、有限标识及计数，不收集原始命令或提示文本。队列、备份及历史不会自动删除。服务未运行时请手动同步、结算过期。导出文件可能有敏感内容，交接前自行阅读。
4. 实验性 Worker 运行 deadline 工作流，管理进程每约 5 秒检查队列及本地截止。它不接受来自未鉴权 Temporal 的执行指令。工作流不接收项目内容、路径或密码。请勿在共享电脑上启动服务。普通退出 DSH 不等于关闭后台服务。worker 阶段才表示完成启动。失败或长时间没有心跳时，请先检查服务状态，勿直接删除数据库或 PID 文件。
5. 首发未集成 GUI 整体验收、历史计划迁移、原生无人值守建窗、自动推动真实额度恢复或跨版本数据库迁移。仅允许手动转交。若任务超时，保留历史并生成恢复文件，另行授权新代次。不得沿用过期 Attempt、伪造通过或根据未知状态自动重发。

## Recovery · 故障排查

| Signal | Action / 操作 |
|---|---|
| SIGNATURE / DIGEST / LOCAL_CHANGE | Stop. Get a matching plugin and pack from the same release. 保留修改并换用同版官方归档，勿跳过校验。 |
| OWNER_REQUIRED / LOCAL_ONLY | Use the owner's local DSH profile. 仅在本机所有者会话使用。 |
| PREVIEW_REQUIRED / USER_MODIFIED | Inspect hooks.json and backups, then preview again. 不自动覆盖用户修改。 |
| INSTALL_LOCK | Confirm all DART setup processes are gone. Back up state, then move the stale state/setup.lock aside and retry. 先核实锁属主已退出，备份后移走遗留锁。 |
| BUSY | Stop services, settle attempts and disconnect managed hooks before changing versions. 停止服务、处理活动任务并解除受管 Hook。 |
| PG_ALREADY_RUNNING / PG_IDENTITY | Check the dedicated database process and logs. Never take control of another instance. 不接管未知服务，切勿删除活动 PID 文件。 |
| NO_ROLLBACK | No previous signed version is available. 首装时无上一版。 |

## Release engineering

Development inputs are Windows x64. The Python build script requires Python 3.11 or later, a local input directory and the checked-in lock. Obtain inputs from the recorded sources and preserve the filenames. Place wheels in wheels/, notice texts in notices/ and all other files directly in the input directory. The exact Bridge and Quota tarballs are also inside the signed runtime. Dependency source commits are in packaging/candidate.json. Review hashes independently before updating a lock. Do not use --freeze during ordinary builds.

```powershell
python packaging/build.py C:\DART-build\inputs C:\DART-build\publish
pwsh -NoProfile -File packaging/sign.ps1 -Manifest dsh/plugin/release.json
node packaging/verify.mjs C:\DART-build\publish
Set-Location dsh/plugin
npm pack --ignore-scripts --pack-destination C:\DART-build\publish
```

The manager's public key is pinned in public.json. A change in that key needs independent review. The signing key lives outside the repository, encrypted by Windows DPAPI for the release user. It is a project signature, not a Windows certificate. The runtime format uses a DARTPK01 header then length-delimited, compressed regular files. The manager checks the outer signature and hash before unpacking. The release includes an inventory of installed files and a SHA-256 list.

Use a local authenticated npm CLI for the initial version. For later releases configure the npm trusted publisher for chunbo824-tech/DART and npm-publish.yml. The workflow skips v0.1.0 to prevent duplicate initial publication. Each future tag needs its matching, reviewed and signed GitHub release asset before the workflow publishes. No registry token belongs in this repository.

## Verification status · 发布后核验

The release owner opted to defer end-user acceptance. Prior isolated tests cover individual components only. Pending work includes clean-machine and offline installations, existing-profile upgrades, normal first prompts, recovery after interruption, GUI scaling, three independent users, a 24-hour run, real quota reset and desktop delivery. No single test substitutes for that list.

首发按要求先发布，整套实机验收后置。实际用户验证时先使用隔离项目，记录软件版本、安装耗时、断网结果、Hook 读取和信任、线程 ID、事件数、重启与回滚结果。真实额度耗尽仅由用户发起。
