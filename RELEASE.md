## DART v0.1.0 · Windows x64

实验性首发，整套实机验收移至发布后。Install on a disposable project first. End-to-end acceptance remains pending.

- **在线 / Online**　DSH → Plugins → Add plugin → `dsh-dart-manager@0.1.0` or the manager tgz below. Open DART → Install.
- **离线 / Offline**　下载并解压 `DART-0.1.0-windows-x64-offline.zip`，先添加管理插件 tgz，再选择本地 .dartpack。Unzip, add the manager tgz and select the local .dartpack. Install the bundled Bridge and Quota from the displayed plugins directory.
- **依赖 / Requirements**　Windows 11 x64, Codex Desktop, DeepSeek Harness. Private Python 3.13.12, Node 24.21.0, Temporal 1.33.0 and PostgreSQL 17.12 are included.
- **功能 / Features**　中英文面板、用户级安装、SQLite 账本、Codex Hook 配置、两小时手动任务、候选摘要、恢复文件及可选截止时间 Worker。Bilingual manager, local ledgers, hooks, manual attempts, candidate digests, recovery export and optional deadline worker.
- **边界 / Limits**　本机可信单用户使用，Temporal 回环端口无客户端鉴权。仅手动交接，未验证自动续接、真实额度耗尽和长期运行。Trusted single-user use only. Temporal loopback has no client authentication. No unattended resume, quota claim or long-run certification.

[安装与使用 / Instructions](https://github.com/chunbo824-tech/DART/blob/v0.1.0/README.md) · [故障排查 / Operations](https://github.com/chunbo824-tech/DART/blob/v0.1.0/docs/operations.md)

The runtime manifest is signed with a project-controlled Ed25519 key. This does not confer Windows Authenticode trust. 公钥文件 SHA-256 为 `d3d69d901a6d74499de2be12f33f893563d088a625ce08368d844f8593605fa9`。MIT for DART, separate licenses for dependencies.
