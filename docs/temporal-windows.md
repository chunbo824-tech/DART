# Windows x64 Temporal 可行性实测与隔离探针（PK-A）

**日期：** 2026-12-28（UTC 2026-12-27）
**发行目标：** Windows x64 首期 v0.1.0（本任务只提供 PK-A 可行性证据，不修改版本、不执行发布）
**状态：** 仅隔离开发服务器探针通过；未建立生产部署方案，不能作为生产就绪或标准模式放行依据。

## 摘要

- 现有核心 [dart-core/pyproject.toml](../dart-core/pyproject.toml) 为 0.2.0，声明 Python `>=3.11`，Temporal SDK 为可选依赖 `temporalio>=1.15,<2`；[temporal_backend.py](../dart-core/dart_core/temporal_backend.py) 已包含 `dart.task.v1` 工作流、持久化 `wait_condition` 定时器、稳定工作流 ID 和 `REJECT_DUPLICATE`。SDK 是客户端/Worker 库，不是生产 Temporal 服务器。
- 本机提供的 Temporal CLI 为 1.11.0（Server 1.33.0、UI 2.61.0）。`temporal server --help` 只列出 `start-dev`；其帮助明确警告该开发服务器不适用于生产并跳过部分 HTTP 安全检查。所提供 CLI 与 checkout 中没有可用的原生 Windows 生产服务器部署路径。
- 新增 [tests/pka_temporal.py](../tests/pka_temporal.py)：只启动自有的 `temporal server start-dev --db-filename <临时目录>` 子进程，绑定 `127.0.0.1` 的随机空闲端口，使用独立临时目录与专用命名空间；通过 `netstat -ano` 确认监听 PID 就是自有子进程后才连接；只通过自己的 Popen 句柄停止进程。
- 本地 Windows x64 实测：17/17 检查通过，耗时 7502 ms；开发服务器停止并重启后，SDK 仅按工作流 ID 查到同一 RUNNING 工作流（同一 run ID），历史未丢失，收到信号后由新 Worker 完成，最终为 1 次启动、2 次 Activity 完成、1 次信号、1 次完成。临时目录已删除。
- 该结果只证明“带 SQLite 文件的开发服务器能跨重启保留并继续一个等待中的独立测试工作流”。长时间运行、生产级服务、高可用/备份/升级、TLS/认证、服务托管、DART 核心工作流集成及真实额度/模型/桌面路径均**未实测**。

**English summary:** The existing `dart-core` 0.2.0 optional Temporal backend targets Python ≥3.11 with `temporalio>=1.15,<2`; it is client/worker code, not a server. The supplied Temporal CLI 1.11.0 (Server 1.33.0) exposes only `server start-dev`, which its own help marks as not for production. The new isolated probe starts its own loopback `start-dev --db-filename` child in a fresh temporary directory on random ports, verifies the listening PID is that child, creates an independent SDK workflow, stops the server while the workflow is waiting, restarts it on the same store, finds the workflow by ID with the same run ID, and completes it from a fresh Worker. All 17 checks passed locally on Windows 11 x64 (build 10.0.26300), CPython 3.14.7, `temporalio` 1.38.0, in 7502 ms. This is development-server persistence evidence only, **not** a production deployment or standard-mode approval; untested items are listed below.

## 1. 范围与隔离边界

- 只写本任务允许的两个文件：[tests/pka_temporal.py](../tests/pka_temporal.py) 与本文档。未修改现有核心、宿主、插件、权限、账户、Git 配置或真实账本。
- 未运行真实模型、未创建窗口、未进行任何桌面操作、未读取凭据或私有会话、未使用非回环网络。
- 未执行 commit、push、tag、发布或部署；未委派。
- 单次实测使用本地临时目录中的自有 SQLite 文件；探针退出后临时目录删除，进程退出并确认 4 个自有端口全部关闭。

**English:** Scope was limited to the probe and this note. No production data, hosts, accounts, credentials, models, windows, desktop input, network services, or release actions were used.

## 2. 现有核心检查

以下为静态检查结果；本任务未重跑 `dart-core` 既有测试套件，因此不把历史通过数当成本次验证。

| 位置 | 检查结果 |
|---|---|
| [pyproject.toml](../dart-core/pyproject.toml) | `dart-core` 0.2.0；`requires-python = ">=3.11"`；唯一必需依赖 `jsonschema>=4.18`；`[project.optional-dependencies] temporal = ["temporalio>=1.15,<2"]`。安装 SDK 不等于启动服务器。 |
| [temporal_backend.py](../dart-core/dart_core/temporal_backend.py) | 定义工作流 `dart.task.v1`、活动 `dart.ledger.v1` / `dart.stage.v1`；`_wait` 用 `workflow.wait_condition(..., timeout=...)` 作为持久化工作流定时器；`TemporalBackend` 以 outbox 行 ID 为工作流 ID 并使用 `WorkflowIDReusePolicy.REJECT_DUPLICATE`；Worker 需要显式任务队列和（对 C 管理任务）显式受控策略。 |
| [test_p5_backends.py](../dart-core/tests/test_p5_backends.py) | 实时 Temporal 用例仅在设置 `DART_TEMPORAL_CLI` 或 `DART_TEMPORAL_ADDRESS` 时运行；否则整类 skip。服务可通过 `WorkflowEnvironment.start_local(dev_server_existing_path=...)` 或其外部地址接入。 |
| [test_f_temporal.py](../dart-core/tests/test_f_temporal.py) | 仅在设置 `DART_TEMPORAL_ADDRESS` 时运行，并强制该地址为回环地址；通过真实 Temporal 工作流调度受控活动，不接触真实额度/桌面。 |
| 原有 checkout 结构 | 原有内容仅有 `dart-core` 与空 `docs` 目录（本任务新增 `tests/pka_temporal.py` 与本文档）；未发现 Windows 服务安装器、生产 Temporal Server 配置、TLS/认证、备份/升级或进程监督实现。 |

**English:** Static inspection only: the optional backend already has durable timers, stable workflow IDs, duplicate-start rejection, and explicit worker queues/policies. Live core tests are opt-in through environment variables and were not re-run here. No production server packaging, supervision, TLS, backup, or upgrade tooling was found in this checkout.

## 3. 本机可用的原生方案与限制

实测命令入口（只读帮助）：

- `temporal --version` → `temporal version 1.11.0 (Server 1.33.0, UI 2.61.0)`。
- `temporal server --help` 的 `Available Commands` 只有 `start-dev`。
- `temporal server start-dev --help` 明确显示：开发服务器“not intended for production use”，且“skips certain HTTP security checks”；`--db-filename` 用于跨进程重启保留工作流状态；另有 `--headless`、`--ip`、`--port`、`--http-port`、`--metrics-port`、`--ui-port`、`--namespace`。

因此在本机当前可用的原生路径是：

```text
temporal.exe server start-dev --db-filename <probe-owned-temp>\temporal-state.db
  --ip 127.0.0.1 --ui-ip 127.0.0.1 --headless --ui-disable-news-fetch
  --port <random> --http-port <random> --metrics-port <random> --ui-port <random>
  --namespace <probe-owned-random>
```

这只是**独立开发/故障模拟服务器**。CLI 自身已将其排除在生产用途之外；本探针又只覆盖单进程、单 SQLite 文件、一次停止/重启。Docker、WSL、Temporal Cloud、外部 Temporal 或独立生产服务端二进制不在本任务实测范围，也未引入。

本机 SDK 环境实测为 CPython 3.14.7、`temporalio` 1.38.0，满足 `>=3.11` 与 `>=1.15,<2` 的声明范围。`pyproject.toml` 中没有保证所有 Python/CLI/SDK 组合的兼容矩阵，本探针只记录下表这一组。

**English:** Only the development server (`server start-dev`) is exposed by the supplied CLI. It supports an explicit SQLite file across restarts, which the probe uses, but its own help marks it as non-production and notes skipped HTTP security checks. No production Server binary, container, WSL, or cloud dependency was introduced or tested.

## 4. 探针工具

文件：[tests/pka_temporal.py](../tests/pka_temporal.py)。仅依赖 Python 标准库和已安装的 `temporalio`；不引用 `dart-core` 代码，也不写入业务账本。

运行前提：原生 Windows x64、带有 `temporalio` 的 Python 解释器、操作者提供 Temporal CLI 路径（或 `DART_TEMPORAL_BIN`，或 PATH 中的 `temporal`）。

```powershell
& "<path-to-python>" -B tests\pka_temporal.py --temporal-bin "<path-to-temporal.exe>"
# 可选：--json-out "<report-path>"  --startup-timeout 60 --operation-timeout 45 --shutdown-timeout 15
```

也可以在具备对应 SDK 的环境中设置 `DART_TEMPORAL_BIN` 后省略 `--temporal-bin`，或直接使用 PATH 中的 `temporal`。探针会自行创建和删除其临时目录；不需要、也不会写入系统级 Temporal 数据。

### 4.1 探针流程与职责

1. 校验 Windows x64、导入 `temporalio`、读取 CLI `--version` 输出并计算该二进制的 SHA-256 与大小；不输出二进制路径。
2. 创建 `tempfile.mkdtemp(prefix="dart-pka-temporal-")`；在 `127.0.0.1` 上为 gRPC、HTTP API、metrics、UI 各分配一个新的随机空闲端口（同时持有套接字直到四个端口都取完，避免重复）。
3. 用最小允许列表构造子进程环境：仅系统变量与指向临时目录的 `HOME`/`USERPROFILE`/`APPDATA`/`LOCALAPPDATA`/`TEMP`/`TMP`；不继承用户 API key、Temporal 客户端配置等；以 `CREATE_NO_WINDOW` 启动，不创建控制台窗口。
4. 启动自有 `temporal server start-dev`，传入 `--db-filename`、随机端口、`--headless`、`--namespace pka-<随机>` 等参数。等待 gRPC 端口监听；用 Windows `netstat -ano` 的 TCP 监听行（不依赖状态列语言）确认该端口的监听 PID 集合**恰好等于**刚启动的子进程 PID，否则不连接并失败。
5. SDK 以专用命名空间连接（显式 identity），读取系统信息确认服务可用；检查 SQLite 文件已创建。
6. 启动独立测试工作流 `pka.temporal.devserver.probe.v1`（不是 DART 的 `dart.task.v1`）：Activity `before` 完成后进入 `waiting-for-release` 等待信号。通过查询确认阶段，校验重启前历史为 1 次工作流启动、1 次 Activity 完成、0 次信号、0 次完成。
7. 关闭第一个 Worker；只通过该自有子进程的 Popen 句柄停止（`terminate()`；等待超时才 `kill()` 同一句柄；不按镜像名/端口杀进程）。确认 4 个端口均不再接受连接。
8. 用同一 SQLite 文件、同一组端口、同一命名空间再次启动自有 `start-dev` 并重复 PID 所有权检查。
9. 新 SDK 客户端**仅按工作流 ID** 查回句柄（不传 run ID）：验证状态 RUNNING、工作流类型匹配、run ID 与重启前相同、历史计数未变。启动新 Worker，查询确认重放后的阶段仍为 `waiting-for-release` 且尚未释放，然后发送 `release` 信号；校验最终结果，并确认最终历史为 1 次启动、2 次 Activity 完成、1 次信号、1 次完成，状态 COMPLETED、同一 run ID。
10. 再次只停止自有子进程并确认端口关闭；删除临时目录；输出脱敏 JSON 并用 17 项检查及缺失检查计算 `summary.passed`。失败时同样会清理并输出带脱敏错误信息与检查明细的 JSON。

停止约束：探针只保存 `subprocess.Popen` 句柄并对其调用 `terminate()`/`kill()`；不扫描、不连接、不停止任何其他 Temporal 进程，不按端口结束进程。重启前后都验证监听 PID 是自有子进程，否则拒绝连接。

### 4.2 参数与输出

| 参数 | 默认 | 作用 |
|---|---|---|
| `--temporal-bin <path>` | 空 | Temporal CLI 路径；为空时使用 `DART_TEMPORAL_BIN`，再回退到 PATH 中的 `temporal` |
| `--json-out <path>` | 空 | 可选：除 stdout 外，另写同一份脱敏 JSON |
| `--startup-timeout <秒>` | 60 | 每次等待自有服务器监听的上限 |
| `--operation-timeout <秒>` | 45 | 每个 SDK 操作、查询/完成阶段的上限 |
| `--shutdown-timeout <秒>` | 15 | 停止自有进程后的等待上限 |

退出码：`0` 全部预期检查通过；`1` 任一检查失败、出现意外异常或 `--json-out` 写入失败；`2` 参数用法错误。参数解析成功后，探针运行在 stdout 输出一个 JSON 文档（`schema = "dart-pka.temporal-probe.v1"`）；`--help` 只输出用法，不启动任何进程。

JSON 包含：`platform`、`components`（Python、temporalio、Temporal CLI 版本、CLI 二进制 SHA-256 与字节数）、`isolation`、逐项 `checks`（名称、是否通过、结构化明细）、`failure`（成功为 `null`）、`summary`（通过数、失败数、预期数、缺失检查、耗时、`production_ready: false` 与声明范围）以及 `limitations`。成功输出**不包含**本地路径、端口、PID、用户名、主机名、环境变量、原始命名空间/任务队列/工作流 ID 或服务器日志；工作流仅给出随机 ID 的 SHA-256 以便关联。失败信息与服务器日志尾部会用已知路径/标识替换后再输出。

**English:** The probe is parameterized by CLI path, optional JSON file, and startup/operation/shutdown timeouts. It uses fresh random loopback ports, a fresh temp dir, a minimal child environment, a dedicated namespace, and a listener-PID ownership gate before any SDK connection. Output is one redacted JSON report; success frees ports and removes the temp dir, and only the probe's own Popen child is ever stopped.

## 5. 本地实测结果

执行环境（来自探针 JSON）：Windows 11（`release = "11"`，`version = "10.0.26300"`），原生 x64（`AMD64`）；CPython 3.14.7；`temporalio` 1.38.0。

| 组件 | 实测版本 / 身份 |
|---|---|
| Temporal CLI | `temporal version 1.11.0 (Server 1.33.0, UI 2.61.0)`（探针使用 `--headless`，未使用 UI） |
| CLI 二进制 | 125,232,128 字节；SHA-256 `c1ee96e228f0f742ecb98b02739037294bf83ad0e92062ea8ed990eed4a2f012` |
| Python SDK | `temporalio` 1.38.0（CPython 3.14.7） |
| 运行时间 | 2026-12-27T18:18:04Z 至 2026-12-27T18:18:12Z，7502 ms |
| 结果 | 17/17 通过，0 失败，0 缺失检查；`production_ready: false` |

另一次独立重复运行（2026-12-27T18:19:12Z 至 2026-12-27T18:19:20Z）同样 17/17 通过、7697 ms；工作流 ID 哈希（`31c030ef…`）与首次（`b656c699…`）不同，符合每次运行使用新的随机命名空间/任务队列/工作流 ID/临时目录与端口的预期。

脱敏输出节选（实际运行的版本、组件与摘要；完整逐项检查由上述运行命令打印）：

```json
{
  "schema": "dart-pka.temporal-probe.v1",
  "kind": "isolated-temporal-dev-server-persistence-probe",
  "platform": {"system": "Windows", "release": "11", "version": "10.0.26300", "machine": "AMD64"},
  "components": {
    "python": {"version": "3.14.7", "implementation": "CPython"},
    "temporal_sdk": {"name": "temporalio", "version": "1.38.0"},
    "temporal_cli": {
      "version_line": "temporal version 1.11.0 (Server 1.33.0, UI 2.61.0)",
      "cli_version": "1.11.0",
      "server_version": "1.33.0",
      "ui_version": "2.61.0",
      "sha256": "c1ee96e228f0f742ecb98b02739037294bf83ad0e92062ea8ed990eed4a2f012",
      "size_bytes": 125232128
    }
  },
  "summary": {
    "passed": true,
    "checks_passed": 17,
    "checks_failed": 0,
    "checks_expected": 17,
    "missing_expected_checks": [],
    "duration_ms": 7502,
    "finished_at": "2026-12-27T18:18:12Z",
    "production_ready": false,
    "claim": "isolated Temporal development-server persistence probe only; not production evidence"
  }
}
```

逐项检查（全部 `passed: true`）：

| 检查名 | 实测要点 |
|---|---|
| `windows_x64` | Windows / AMD64 |
| `sdk_import` | `temporalio` 1.38.0 导入成功 |
| `temporal_cli_version` | 读取到上表版本行 |
| `server_start_1` | 自有 `start-dev` 子进程监听；gRPC 监听 PID 恰好为该子进程 |
| `sqlite_file_created` | `--db-filename` 生成普通文件（当时 667,648 字节） |
| `sdk_connect_1` | 专用命名空间连接与系统信息读取成功；服务端报告 1.33.0 |
| `workflow_started` | 独立类型 `pka.temporal.devserver.probe.v1` 启动；随机工作流 ID/任务队列/命名空间 |
| `workflow_waiting_before_restart` | 状态 RUNNING、阶段 `waiting-for-release`；历史 1 启动 / 1 Activity 完成 / 0 信号 / 0 完成 |
| `server_stopped_1` | 自有句柄终止的是仍存活的子进程（`already_exited: false`，Windows 退出码 1）；gRPC/HTTP/metrics/UI 端口全部关闭 |
| `server_start_2_same_store` | 同一 SQLite 文件与命名空间重启；gRPC 监听 PID 再次等于新自有子进程 |
| `sdk_connect_2` | 重启后 SDK 连接与系统信息读取成功；服务端报告 1.33.0 |
| `workflow_found_by_id_after_restart` | 仅按工作流 ID 查回；`same_run_id: true`，RUNNING，类型匹配 |
| `history_preserved_after_restart` | 历史仍是 1 启动 / 1 Activity 完成 / 0 信号 / 0 完成 |
| `workflow_completed_after_restart` | 新 Worker 重放后仍处于等待阶段；发送 `release` 后结果与契约一致（`result_verified: true`） |
| `history_verified_final` | 状态 COMPLETED、同一 run ID；历史 1 启动 / 2 Activity 完成 / 1 信号 / 1 完成 |
| `server_stopped_2` | 第二次只停止自有句柄（`already_exited: false`，退出码 1）；4 个端口全部关闭 |
| `temp_dir_removed` | 探针临时目录已删除 |

说明：Windows 上 `Popen.terminate()` 会直接终止该子进程，所以本次是**进程被终止后重启恢复**，不是优雅关闭或 `SIGTERM` 重放测试；两个服务器进程的退出码为 1，这是终止结果，不是探针失败。探针只按工作流 ID 查回（没有把 run ID 作为查询参数），随后比较 run ID 以证明是同一执行。

**English observed result:** On Windows 11 x64 build 10.0.26300 with CPython 3.14.7, `temporalio` 1.38.0, and Temporal CLI 1.11.0 (Server 1.33.0), all 17 checks passed in 7502 ms. The first owned dev server was terminated (exit code 1) after the workflow reached `waiting-for-release`; after restart on the same SQLite file, lookup by workflow ID returned the same run ID in RUNNING state with unchanged history. A fresh Worker replayed the waiting state, accepted the `release` signal, and completed the workflow with the expected result and final history (1 started, 2 activities completed, 1 signal, 1 completed). Both listener ownership checks matched the spawned child PID; all four ports closed after each stop; the temp directory was removed.

## 6. 生产差距与未实测项

下表全部为**未实测 / 未核验**，不得从上面的开发服务器结果外推。按实施计划 §7 与 §9，标准模式的长期运行方案仍未裁决，开发服务器回归不能作为生产部署证明。

| 项目 | 状态 | 说明 |
|---|---|---|
| 原生 Windows x64 的生产级 Temporal Server 部署 | 未建立、未实测 | 所提供 CLI 的 `server` 仅有 `start-dev`，且其帮助明确不面向生产；checkout 未提供生产安装/服务配置；未引入 Docker/WSL/云。 |
| 高可用、复制、多节点、故障切换 | 未实测 | 探针只运行单个开发服务器子进程与一个本地 SQLite 文件。 |
| 一致性备份/恢复（账本 + 交接日志 + 授权代次 + 调度存储） | 未实测 | 未复制活动 SQLite 主文件，也未演练恢复点。 |
| 升级、回滚与旧工作流历史兼容 | 未实测 | 只使用同一 CLI/SDK 版本停止再启动。 |
| 长时间运行：24 小时、真实两小时期限、5 小时 01 分恢复、跨日/睡眠/锁屏/时钟变化 | 未实测 | 单次运行约 7.5 秒，仅验证一个等待中的测试工作流跨重启完成。 |
| 持久化定时器跨重启、Worker 心跳/崩溃、重放与 `Replay` 校验 | 未实测（本探针） | 本探针用信号等待推进；现有核心有 `wait_condition` 定时器与相关测试，但本任务未重跑。 |
| TLS/mTLS、认证、多用户、非回环访问 | 未实测 | 仅绑定 127.0.0.1，无凭据、无 TLS。 |
| Windows 服务/登录自启、进程监督、资源占用基线、磁盘上限 | 未实测 | 探针只在一次运行中启动/停止子进程；无长期资源数据。 |
| 故障注入：端口被占用、启动失败、崩溃循环、数据库损坏/磁盘满、优雅关闭 | 未实测 | 只实测了正常启动、监听 PID 所有权与一次 Windows 强制终止后的恢复。 |
| DART `TaskWorkflow`/`TemporalBackend`/Worker 与本探针之外的集成 | 未实测 | 仅静态检查核心；本探针使用独立测试工作流，未连接 DART 业务账本。 |
| 许可、再分发条件、签名与来源证明 | 未核验 | 仅记录 CLI 的版本、大小与 SHA-256；未做发行合规审查。 |
| 其他 Windows 构建号、ARM64、其他 Python/Temporal CLI/SDK 版本组合 | 未实测 | 只记录上表这一组。 |
| 真实模型、DSH、Codex、建窗、桌面操作、项目、账户、真实额度/账本 | 未执行（任务禁止） | 本探针不调用这些组件；结果不能替代 P7 验收或 T01–T23 的适用项。 |

**English gaps:** Production Windows x64 deployment, HA/replication, consistent backup/restore, upgrade/rollback, long-duration/wall-clock/sleep/clock-change behavior, TLS/auth, service supervision, resource baselines, fault injection, durable timers across restart, licensing/provenance, other version/platform combinations, and DART business integration were not tested. No real model, DSH, Codex, window, desktop, account, or ledger path was used. This probe must not be cited as evidence that standard mode is production-ready.

## 7. 结论

本次实测成立的最小结论是：在上述 Windows x64、CLI 1.11.0（Server 1.33.0）与 SDK 1.38.0 组合下，探针自有的 `temporal server start-dev --db-filename` 可以把一个等待中的独立 SDK 工作流保存到本地 SQLite，并在子进程被终止、服务器用同一存储重启后，按工作流 ID 查回同一 run、保留历史并由新 Worker 完成。探针的端口/临时目录/进程停止边界按上述方式约束并已验证。

这不构成长期运行或生产方案：开发服务器被其自身帮助明确标为不适用于生产，长时间、故障、备份恢复、升级、TLS/认证和服务托管等均未实测。标准模式的 Temporal 长期方案仍需按计划单独裁决；在此之前不得宣称标准模式已通过或可用。

**English conclusion:** The demonstrated result is limited to development-server persistence across one forced stop/restart for one waiting SDK workflow on this single Windows x64 host and version set. A production-capable long-running Temporal deployment on native Windows x64 remains unproven and still requires a separate decision; this probe is not production evidence.
