# DSH 0.3.0-rc.5 插件安装与扩展入口（PK-A 只读调查）

范围：仅静态读取本机已安装的 Windows x64 DeepSeek Harness 0.3.0-rc.5 应用发行包。没有启动 DSH、导入或执行插件代码、调用模型、操作桌面、联网、安装/卸载包、读取 profile、凭据或私有会话，也没有修改安装。

证据坐标均相对于传入的 `app.asar`；下文 `A/` 表示归档根，`P/` 表示 `dsh/node_modules/@deepseek-ai/`。复核命令：

```text
node tests/pka_dsh.mjs <installed-app.asar> [--json]
```

探测脚本见 [tests/pka_dsh.mjs](../tests/pka_dsh.mjs)。它在 Node 中只读解析 ASAR 头与所检查的源码切片；不依赖本机绝对路径、不执行归档内代码、不写文件。2026-12-28 在 `win32/x64` 上运行，21/21 项静态检查通过。

## 摘要 / Summary

### 中文摘要

1. **已确认的安装接口**：Host 侧是 `ctx.pluginManager`（`PluginManager` 服务，方法经 `@Remote` 暴露给官方 Web UI），另有代理工具 `plugin_manager`（8 个 action：`list_plugins`、`list_bundles`、`set_plugin`、`set_bundle`、`install_bundle`、`remove_bundle`、`list_version_exemptions`、`set_version_exemption`）。日常使用的是 **Plugins** 页面：**Add plugin** 接受 npm 包规格、Git、tarball 或绝对本地路径；它只是 `pluginManager` Remote 的 UI。`installBundle` 实际调用 `pnpm add`，不是进程内安装器。
2. **依赖注册**：可安装单位必须是声明了 `dsh.bundle.patch` 的 bundle。bundle 的 `cordis.patch.yml` 可插入插件行；当行名是裸包名且该包在 bundle 的 `dependencies`/`optionalDependencies` 中声明时，运行时绑定到该 bundle 解析出的包。`peerDependencies`/`devDependencies` 不参与这个绑定。Cordis 的 `export const inject` 是服务依赖；`dsh.client.inject` 是浏览器包行到达/组合边，**不是** Cordis 服务注入。
3. **离线安装**：`InstallBundleOptions` 没有 offline 字段。支持绝对本地目录、`file:`/`link:` 绝对路径和本地 tarball 作为安装输入，但仍交给 pnpm；因此“完全断网可安装”取决于 pnpm store/cache 与依赖闭包，本次没有断网实测。已随安装提供的可选 bundle 可直接启用；离线 Official 目录和元数据存在，不等于任意第三方包可完全离线安装。
4. **最小管理插件**：一个包可同时带 Host 面和 Web Client 面：`exports["."]` 为 Host 入口，`exports["./client"]` 为**已构建的**浏览器产物，`dsh.bundle.patch` 插入一个裸包名 Loader 行，`dsh.client.platform: "web"` 让 `dsh-client-modules` 自动挂接同一包的浏览器半边。GUI 通过 Web Client slots 注册；最省改动的是复用现有 Plugins 页面的 `plugins.tab` 等 slot，或注册 `sidebar.panellist` + 匹配的 `main` 面板。**没有验证到原生 Electron 菜单/窗口的受支持插件入口**；已确认的 GUI 注册面是 Web Client。
5. **语言切换**：内置 8 种 UI 语言 `zh, en, ja, es, fr, de, ru, pt`。用户入口是 **Settings → General → Language**（`settings.general.item`，`id: 'language'`），切换即时生效并通过 `locale/change` 广播；偏好持久化为 Host 设置 `locale.preference`。插件用 `ctx.locale.register` 注册字典，外部语言包用 `ctx.locale.addLanguage`；slot 渲染的文字无需刷新页面。注册时已捕获的静态文字不会自动重取语言。
6. **重载入口**：Host 侧随基础 profile 提供 `hmr` 行（`@deepseek-ai/dsh-hmr`；默认 `root: []`，只监视 profile/配置，源码根目录监视需另行配置）；Web 侧提供 `client-hmr`。管理操作在 HMR 存在时走 `PluginManager.reload()` → `hmr.reconcileProfile()`；对已启用 row 再调用 `setPluginEnabled(entryId, true)` 是可复核的“重新组合/重载文件”入口。**`plugin_manager` 没有 `reload` action**；Plugins 页面的 **Refresh** 只重读列表，不是 Host 重载。跨 Host release 时浏览器仍需刷新页面。
7. **Windows x64 的边界**：`dsh.bundle.platforms` 只比较 `process.platform`（例如 `win32`），没有 `arch` 字段；`win32/x64` 的架构限制不能靠 DSH 的 bundle 平台声明实现，必须由 DART 的打包/发行流程约束。目标产品版本 v0.1.0 不属于 DSH 探测结果。

### English summary

- **Verified static surfaces (DSH 0.3.0-rc.5, installed app.asar):** Host service `ctx.pluginManager` (`PluginManager`, `@Remote` methods), the agent tool `plugin_manager` (8 actions; no `reload`), the existing **Plugins** page, and CLI `dsh plugin --profile <name> <pnpm args>` (pnpm forwarder; reserved `desktop` profile is gated by the Desktop app). `installBundle` runs `pnpm add`; management only accepts bundles with `dsh.bundle.patch`.
- **Dependencies:** inserted bare-package rows are bound to the first selected bundle that declares the package in `dependencies`/`optionalDependencies`; peer/dev declarations are not bound. Cordis `inject` is service injection. `dsh.client.inject` is a package-row browser composition edge, not service injection.
- **Offline:** absolute local directories, `file:`/`link:` paths, and local tarballs are accepted specs, but `InstallBundleOptions` has no offline mode and installation still goes through pnpm. No cut-network install was attempted, so full offline install is unproven. Shipped optional bundles can be enabled without a download; offline Official catalog metadata is not a general offline package guarantee.
- **Minimal plugin / GUI:** one package may declare `dsh.bundle.patch`, `dsh.client.platform: "web"`, `exports["."]` and `exports["./client"]`; a bare-package Loader row loads the Host half and the client module system attaches the built browser half. GUI registration uses Web Client slots (`plugins.tab`, `sidebar.panellist` + `main`, `settings.section`, etc.). No supported native Electron menu/window plugin surface was confirmed.
- **Locale:** eight built-in UI locales (`zh, en, ja, es, fr, de, ru, pt`), switched in **Settings → General → Language**, effective immediately and persisted as `locale.preference`. Plugins register dictionaries via `ctx.locale.register`; language packs use `ctx.locale.addLanguage`.
- **Reload:** Host `hmr` row plus `client-hmr`; `PluginManager.setPluginEnabled(id, true)` on an already-enabled row recomposes/reloads through `hmr.reconcileProfile()`. There is no `plugin_manager` reload action; the **Refresh** button only rereads lists. A Host release change still requires a page refresh.
- **Platform gate:** `dsh.bundle.platforms` is OS-only (`process.platform`, e.g. `win32`) with no architecture field. Windows x64 enforcement must be owned by DART packaging/release.

## 1. 实测边界

本次完成的是**静态接口核验**：

- 归档内 `@deepseek-ai/dsh-desktop`、`@deepseek-ai/dsh-desktop-runtime`、`@deepseek-ai/dsh` 均为 `0.3.0-rc.5`；
- 只读探测在 `win32/x64` 上执行，21/21 项通过；
- 核对的是归档中的源码、类型、README、profile patch 和包清单元数据，且这些文件存在于本机发行包。

以下**未验证**，不得据此宣称通过：实际安装/卸载/更新、pnpm 解析与下载、断网安装、插件加载失败/回滚、真实 Web GUI 渲染、slot 注册运行结果、语言切换后的视觉结果、HMR 实际重载、桌面原生菜单/窗口、其他 DSH 版本。本次没有修改 profile 或安装，没有执行归档内的 JavaScript，也没有读取任何用户数据。

## 2. 接口与宿主 UI 的区别

| 面 | 真实入口 | 能做什么 / 不能据此推断什么 | 主要证据 |
|---|---|---|---|
| Host 服务接口 | `ctx.pluginManager`（`PluginManager extends TypertRemoteService`） | Host Node 进程内的权威管理实现；`inspect`、`installBundle`、`removeBundle`、`setPluginEnabled`、`setBundleEnabled`、`updateBundle`、`waitForInstall`、`cancelInstall` 等。返回的 `ChangeResult.application` 才是“是否已生效”的权威结果。浏览器不能直接取得这个 Host `ctx`。 | `P/dsh-plugin-manager/src/index.ts` |
| 模型工具接口 | `plugin_manager` | `list_*`、`set_*`、`install_bundle`、`remove_bundle`、版本豁免；没有 `reload`。每次 action 先走 `danger-full-access` 或审批门；安装的 Host 代码在 workspace 沙箱外运行。工具定义不等同于 GUI 已显示。 | `P/dsh-plugin-manager/src/tools.ts` |
| 现有宿主 UI | **Plugins** 侧栏页面的 Add plugin / 开关 / Versions / Remove；**Settings → General → Language** | 这些是 `dsh-client-ui-plugin-manager` / `dsh-client-locale` 的浏览器实现，调用 `ctx.remote.pluginManager.*` 等 Remote。插件列表页需要访问 `pluginManager/listBundles`；没有 profile-backed Host 时显示不可用。按钮/页面本身不是安装 API；不调用对应 Remote 不会改变 Host 状态。 | `P/dsh-client-ui-plugin-manager/src/client/index.ts`、`P/dsh-client-ui-plugin-manager/README.md` |
| CLI | `dsh plugin --profile <name> <pnpm args>` | 只是把参数转给 profile 目录中的 pnpm（如 `add <spec>`、`remove <name>`）。不是进程内重载入口；普通启动器拒绝将 `desktop` profile 交给 CLI（`rejectElectronProfile`），Desktop 应用持有的 profile 由应用载体管理。 | `P/dsh/src/args.ts`、`P/dsh/src/plugin.ts` |
| 插件提供的 GUI | `dsh.client.platform: "web"` + `exports["./client"]` + Web Client slots | 只注册浏览器界面。需要对应的 Host Loader 行存在、包已启用且浏览器产物存在；不会自动增加 Host 服务、工具或权限。 | `P/dsh-client-modules/src/index.ts`、`P/dsh-client-modules/src/client/manifest.ts` |
| Plugins 页面扩展 slot | `plugins.tab`、`plugins.bundle.config`、`plugins.row.config`、`plugins.detail.section` 等 | 供第三方插件在现有 Plugins 页面增加标签、配置区或详情区；其存在依赖 Plugins 页面和访问权限。`plugins.tab` 只接收已经确认的精确版本安装/更新回调，不能替代 Add plugin 的任意规格输入。 | `P/dsh-client-ui-plugin-manager/src/client/slot-contract.ts` |

**判读规则：** Host 接口（服务/工具/CLI）决定 profile 与运行时状态；宿主 UI 是这些接口的一个消费者和展示层。单有 slot 不代表 Host 已安装/启用任何东西；单有 Host 服务方法也不代表界面会自动出现。

## 3. 插件安装

### 3.1 可用入口与结果

- `pluginManager.inspect(spec, options?, signal?)`：安装前查看规格形态；registry 包会查 registry，本地路径读其 `package.json`，git/tarball 回答形态与 host。**检查不等于安装**，注册表查询仍需要网络或 registry 可达。
- `pluginManager.installBundle(spec, options?)`：`InstallBundleOptions` 有无 `enabled`、`saveExact`、`requestId`、`approvedBuilds`、`registry`、`expected`；`enabled` 默认 true。实现运行 `pnpm add <spec>`，随后检查 `dsh.bundle`、兼容性与平台，再选择 bundle 并尝试应用/重载。失败、取消或非 bundle 会回滚 `package.json`/`pnpm-lock.yaml`（文件层面；pnpm 已下载内容可能留下）。
- `setPluginEnabled(entryId, enabled)` / `setBundleEnabled(name, enabled)`：切换当前 profile 的插件行或 bundle 层；不卸载依赖。
- `removeBundle(name)`：取消选择并移除 bundle 依赖；受保护的 management bundle 不可移除。
- `updateBundle(...)`、`listVersions(...)`、`cancelInstall(requestId)`、`waitForInstall(requestId)`：官方页面使用的更新、取消、丢响应恢复接口。
- `plugin_manager` 工具只暴露安装了 profile 的变更入口，不暴露内部 pnpm/文件实现；8 个 action 的精确枚举见探测结果。

`ChangeResult.application` 取值 `applied | restart-required | overridden | failed | cancelled`；`restart-required` 的 `restartReason` 包括 `no-hmr`、`package-moved`、`host-module`、`unmanaged-plugin`、`module-comparison`。调用方必须读取该字段，不能把 pnpm 退出码 0 当作运行中已生效。

### 3.2 安装规格

`parseInstallSpec` 的类型与分支如下：

- **registry**：npm 包名，可带 `@version`/range；
- **path**：绝对路径，以及绝对 `file:` / `link:` 路径；相对路径被拒绝；
- **tarball**：`.tgz`/`.tar.gz` 的本地绝对路径或 HTTP(S) tarball URL；
- **git**：Git 简写、Git URL、托管仓库 URL。

浏览器 Add plugin 与本机服务使用同一规格概念；官方插件管理页面 UI 列出的输入为包名（可带版本）、Git 地址、tarball、绝对本地路径。浏览器端通过 `ctx.remote.pluginManager.installBundle(...)` 调用同一 Host 方法。

### 3.3 离线安装的准确结论

- `InstallBundleOptions` 没有 offline 开关；`installBundle` 仍然执行 `pnpm add`。
- 合法输入包括绝对本地目录、`file:`/`link:` 绝对路径和本地 tarball；这提供了离线来源的入口，但 **DSH 不自行解析/嵌入这些包的依赖闭包**。
- 安装组织方可以把发行包内置为安装目录的可选 bundle，直接通过切换启用，不需要下载；未安装的 Official 目录/元数据可离线读取，但其实际装机仍按运行时的 `installTarget` 走包操作。
- 因此：**“本地来源可安装”已由接口支持；“完全断网安装任意第三方 bundle”未实测且不能由本调查保证。** 发布前如要承诺离线安装，应在隔离环境验证 pnpm store/cache 与全部传递依赖。

### 3.4 CLI 与 Desktop profile

- 普通 `dsh plugin --profile <name> ...` 是 pnpm 的前置参数透传；它会写 profile，而不是调用运行中进程的 `PluginManager`，所以不能当作 live reload。
- 普通启动器在解析参数时明确拒绝 `--profile desktop` / `plugin --profile desktop`，错误为 `profile "desktop" is managed exclusively by the Electron application`；Desktop 应用载体才拥有其 profile 的管理职责。
- `P/dsh/src/plugin.ts` 的 `requireDesktopProfile` 也要求 profile 已由 Desktop 初始化，并提示先完全退出 Desktop 才可运行 `dsh plugin --profile desktop`。本调查没有执行任何此类命令。

## 4. 依赖插件注册

需要区分四个不同机制；它们在源码里并不等价：

| 机制 | 真实语义 | 证据 |
|---|---|---|
| bundle 的 `dependencies` / `optionalDependencies` | 当 bundle patch 插入一个裸包名行时，`mergeBundlePlugins` 把它绑定到**第一个**同时声明该依赖的已选 bundle 的包目录。bundle 安装时由 pnpm 负责把依赖放在可解析位置。 | `P/dsh-app-boot/src/profile.ts` — `mergeBundlePlugins` |
| `peerDependencies` / `devDependencies` | 不参与上述 bundle 行绑定；源码注释明确 peer/dev 声明不会被该 bundle 绑定（运行时仍按 profile 的其他解析规则处理）。 | 同上 |
| Host/Client Cordis `export const inject`（或 class `static inject`） | **Cordis 服务依赖**。缺少提供者时候选插件保持 waiting/pending；提供者出现后可激活；卸载会按 fiber 生命周期清理。例：插件管理层工具注入 `['tools','pluginManager','sandboxPolicy']`；官方 UI 注入 `['slots','locale','remote','remote.pluginManager',…]`。 | `P/dsh-plugin-manager/src/tools.ts`、`P/dsh-client-ui-plugin-manager/src/client/index.ts` |
| `dsh.client.inject` | 浏览器包行到达/组合边，确保所引用的包 factory 先到；**不是** Cordis 服务注入。真正的服务依赖仍写浏览器插件的 `export const inject`。`dsh.client.external` 是基础模块表之外的精确模块请求。 | `P/dsh-package-manifest/src/types.ts`、`P/dsh-client-modules/src/client/manifest.ts` |

版本兼容：Host 插件声明了 `engines.dsh` 时按其范围判定；未声明时按 `@deepseek-ai/dsh` / `@deepseek-ai/dsh-*` peer 范围判定。安装和启动都会检查兼容性。**不要用 `dsh.client.inject` 代替服务依赖，也不要依赖 peer/dev 来绑定 bundle 内插件行。**

bundle 内的 Host 插件必须通过 Loader 行加载；浏览器半边不走独立安装机制。`dsh-client-modules` 从 Loader 行定位包清单，只有**裸包名（package-root）行**带 `dsh.client.platform === 'web'` 且包导出 `./client` 时，才会形成客户端行；子路径插件行不是客户端行。

## 5. 最小管理插件：接口骨架（未安装、未构建、未运行验证）

以下仅说明最小契约，包名/图标/展示文案由正式发行任务决定。需要两个面：

1. 包清单同时声明 bundle（Host 行）与 Web client（浏览器半边）；
2. bundle patch 插入**一个裸包名 Loader 行**；
3. Host 入口导出合法 Cordis 插件（即使暂时无 Host 行为，也必须有可导入的 Host 模块）；
4. 浏览器入口必须是由 DSH 客户机构建链生成的产物，不是随手写的普通 ESM/JSX；
5. 浏览器插件通过 slots 把管理界面挂到现有宿主 UI，或注册自己的全局面板。

示意清单（占位包名，不是本次交付的发行清单）：

```json
{
  "name": "@example/dart-management",
  "version": "0.1.0",
  "type": "module",
  "exports": {
    ".": "./index.js",
    "./client": "./client.js",
    "./package.json": "./package.json",
    "./locale/*.json": "./locale/*.json"
  },
  "files": ["index.js", "client.js", "cordis.patch.yml", "locale/*.json"],
  "dsh": {
    "manifestVersion": 1,
    "bundle": { "patch": "./cordis.patch.yml", "platforms": ["win32"] },
    "client": { "platform": "web" }
  }
}
```

`cordis.patch.yml` 的最小插入形态：

```yaml
- insert:
    - id: dart-management
      name: '@example/dart-management'
```

建议的默认集成面（可逆的 UI 选择）：**复用现有 Plugins 页面**，把管理内容注册到 `plugins.tab`（或只需要配置区时用 `plugins.bundle.config` / `plugins.row.config`）；不要在第一版重造 Add plugin、安装进度和版本更新对话框。只有确实需要独立面板时，再采用 `sidebar.panellist`（侧栏入口）与相同 id 的 `main`（主区域面板）双注册。Host 侧如果只是纯 UI 壳，不需要另写管理服务；若要与已有管理状态交互，应注入/调用 `ctx.pluginManager`（Host）或浏览器侧 `ctx.remote.pluginManager`（受 `remoteAccess` 访问约束），而不是直接写 profile 文件。

DSH 的 `dsh.bundle.platforms` 仅能声明 `win32`；如需保证 Windows x64，不能在 bundle 清单里假装有 arch 校验。插件的 `engines.dsh` 应按实际兼容测试结果决定；不写表示没有声明约束，不等于已完成兼容验证。

## 6. GUI 注册与真实 slot

### 6.1 从包到浏览器行

`P/dsh-client-modules/src/index.ts` 的 `resolveMeta` 从 Loader 行定位最近的包清单，读取 `dsh.client`；仅 `platform === 'web'` 时继续，并解析 `exports["./client"]`。缺 `./client` 会明确报错。浏览器产物应先由构建流程生成；源码启动也不会即时编译客户端产物。

### 6.2 可用注册点（已核对 slot 声明）

- **现有 Plugins 页面扩展**：`plugins.tab`（在 Installed 之后增加标签）、`plugins.add.actions`、`plugins.bundle.activation`、`plugins.bundle.config`（key 为包名）、`plugins.row.config`（key 为 `<包名>#<row id>`）、`plugins.item`、`plugins.detail.actions` / `plugins.detail.badge` / `plugins.detail.section`。
- **全局侧栏面板**：`sidebar.panellist` 列表注册（`id`、`order`、本地化 `label`、图标组件）与 `main` 的 keyed 注册使用**同一个 id**；`main` 是根 keyed slot。参考现有 Plugins 页面自身采用的就是这对入口。
- **设置**：`settings.section` 列表注册页面；`settings.section.view` 是 `ui-settings-general` 注册的 Component Factory，用于按 id 渲染页面；General 的行用 `settings.general.item`（语言切换自身即注册于此，`id: 'language'`）。
- **注册方式**：浏览器插件导出 `apply(ctx)`，通过 `ctx.slots.inject('<slot>', () => ctx.slots.register({...}, Component))` 注册；slot 文字可通过 `locale` 绑定本地化。需要清理/副作用的资源按 Cordis 生命周期使用 `ctx.effect` / `ctx.on`。slot 声明的开放范围、key 与 owner props 以对应包的 `slot-contract`/`contract/slots` 类型为准。

插件显示元数据可放在导出 `locale/*.json` 的 `meta.title` / `meta.description`（可选 `meta.detail`）和图标导出；Plugins 页面按当前 UI 语言选择并回退。它们只影响显示，不等于能力已注册。

### 6.3 未确认的 GUI 面

本发行包中可复核的插件 GUI 注册面是 **Web Client / slots**。没有验证到可用的原生 Electron 菜单或窗口扩展插件 API，因此不把它们列为支持入口。实际渲染、样式、slot 失败呈现和桌面窗口行为仍需后续 GUI 实测。

## 7. 语言切换

- 内置 UI 语言共 8 个：`zh`、`en`、`ja`、`es`、`fr`、`de`、`ru`、`pt`。字典注册的类型基线要求 `zh` 与 `en` 同时存在。
- 用户入口：**Settings → General → Language**，由 `dsh-client-locale` 在 `settings.general.item` 注册（`id: 'language'`）。`setLocale(id)` 是切换入口，切换会发布 `locale/change`；内置字典通过 `ctx.locale.register(ns, { zh, en, ... })` 注册，外部语言包用 `ctx.locale.addLanguage({ id, label, fallback })`，其回退链必须最终到达 `en`。
- 选择即时生效并写入 Host 设置；持久字段为 `locale.preference`（设置 namespace `locale`）。页面通过 locale seat 的响应式订阅重渲染，**slot 渲染的文字无需刷新页面**。
- 插件（包括管理插件）可以使用 `ctx.locale.bind(ns)` 或 slot 注入的 `t`；应在浏览器插件 inject 中包含 `locale`，并用 `ctx.effect` 注册字典。
- 限制：注册时捕获到注册表/命令描述中的静态文字不会自动随语言切换重新翻译；需要后续操作重新注册/读取。插件卡片的 `locale/*.json` 文本和 slot 渲染文字是两条不同的本地化路径。

## 8. 重载入口

| 场景 | 真实入口 | 边界 |
|---|---|---|
| Host 配置/文件重载 | 基础 profile 的 `hmr` 行（`@deepseek-ai/dsh-hmr`），默认 `root: []`；profile manifest、用户 patch、`--patch` 覆盖层被监视；源码根目录监视需另行配置 `root`。 | 没有 HMR 的 profile 只在启动时应用；有 HMR 也可能返回 `restart-required`（`host-module`、`package-moved` 等）。 |
| 通过管理 API 重新组合 | `PluginManager.setPluginEnabled(entryId, true)`（对已启用 row 也可调用）；内部 `writePluginEnabled` 后调用 `reload(requiredIds)` → `hmr.reconcileProfile(requiredIds)`；`setBundleEnabled` 同理。 | HMR 路径在 `hmr.runExclusive` 队列内执行；`hmr.reconcileProfile` 不能在队列外直接调用。没有 HMR 时只是保存状态/验证组合，需重启。 |
| 安装新 bundle 后应用 | `installBundle` 成功后默认选中 bundle 并发布/重载；已有规格重复安装（HMR 开启时）会返回 `already-installed`，不会重新加载。 | 失败/取消恢复 profile 文件；是否真正 `applied` 看结果字段，不只看 pnpm 成功。 |
| Web 客户端行 | `client-hmr` 通过 `pluginEvents/follow` 收到 graph/baseline/rebuilt 帧；`rebuilt` 调浏览器行 `entries.reload(id, rev)`。 | 浏览器重建失败不回滚旧 bundle；同步失败可由页面的 **Retry this page** 重试。Host release 改变时旧页面不会加载新 release 的模块。 |
| GUI 操作 | Plugins 页的 bundle/row 开关调用 `setBundleEnabled` / `setPluginEnabled`，会触发上述 Host 组合。 | **Refresh** 只是重读列表/查询更新；**Retry this page** 只是重试浏览器同步；两者都不是 Host 重载。 |
| 命令行 | `dsh plugin` 写 profile/依赖文件。 | 不调用运行中管理服务和 HMR，不能当作实时重载。 |

`plugin_manager` 的 action 枚举没有 `reload`；没有发现单独的通用“重载当前插件”公开 action/页面开关。可复核的重新组合方式是上面已有的开关入口。

## 9. 不支持项、限制与未确认项

- **离线**：没有 offline 选项，也没有内嵌依赖闭包；本地来源不等于完全离线可安装（未断网实测）。
- **管理单位**：管理 UI/工具只管理声明 `dsh.bundle.patch` 的 bundle；普通依赖（无 bundle）安装不会被当作插件层，安装操作返回 `not-bundle`。`dsh plugin add` 可以装普通依赖，但不会让它出现在可管理的 bundle 列表中。
- **架构**：`dsh.bundle.platforms` 是 OS-only（`win32` 等），没有 arch 字段；Windows x64 必须在 DART 打包/发行侧验证。
- **重载**：没有 `plugin_manager` 的 reload action；Refresh 不是重载；CLI 不触发运行中重载；跨 Host release 需要刷新页面；浏览器重载失败不回滚。
- **依赖**：bundle 行依赖只绑定 `dependencies`/`optionalDependencies`；`dsh.client.inject` 不是服务注入；不存在替代 Cordis `inject` 的自动服务依赖机制。
- **GUI**：只确认 Web Client slots；未确认原生 Electron 菜单/窗口扩展 API。GUI 渲染与实际 slot 行为尚未实测。
- **权限**：`plugin_manager` 每个 action 都受 `danger-full-access` 或会话审批门约束；安装的 Host 代码在 workspace 沙箱之外运行。不要把“有 UI/有服务方法”误认为无需用户授权。
- **管理边界**：当前 profile 的 management/受保护 bundle 不可由自身禁用或移除；不能通过该接口编辑其他 profile 或 agent preset 组合。
- **本次未做**：真实安装、真实模型、建窗/桌面操作、读取 profile/凭据/私有会话、commit/push/tag/发布、任何再委派。

## 10. 证据索引

以下均为归档内相对路径（`P/` = `dsh/node_modules/@deepseek-ai/`），探测脚本按这些路径读取并校验关键符号：

- 版本：`package.json`、`dsh/package.json`、`P/dsh/package.json`
- 安装/服务/工具：`P/dsh-plugin-manager/src/index.ts`（`PluginManager`、`installBundle`、`setPluginEnabled`、`reload`）、`src/tools.ts`（`plugin_manager` 8 actions）、`src/install-spec.ts`（`parseInstallSpec`）、`src/types.ts`（`InstallBundleOptions`、`ChangeResult`、`RestartReason`）、`src/operations.ts`（pnpm 调用、`runPluginCommand`）
- 插件包/依赖/平台：`P/dsh-package-manifest/src/types.ts`（`DshBundleManifest`、`DshClientManifest`）、`P/dsh-app-boot/src/profile.ts`（`mergeBundlePlugins`、bundle patch 路径）、`P/dsh-app-boot/src/bundle-platform.ts`（`assertBundlePlatform`）、`P/dsh-plugin-manager/README.md`
- 浏览器/GUI：`P/dsh-client-modules/src/index.ts`（`resolveMeta`、client 行扫描）、`src/client/manifest.ts`（`parseDshClient`）、`P/dsh-client-ui-plugin-manager/src/client/index.ts`（`sidebar.panellist`、`main`、Plugins 的 children）、`src/client/slot-contract.ts`、`P/dsh-client-ui-sidebar/src/client/contract/slots.ts`、`P/dsh-client-ui-settings/src/client/contract/slots.ts`
- 语言：`P/dsh-client-locale/src/client/index.ts`（`LocaleRuntime`、`addLanguage`、`setLocale`、`settings.general.item`）、`src/locale-settings.ts`（`locale.preference`）、`README.md`（8 个内置语言、即时生效与限制）
- HMR/重载：`P/dsh-base/cordis.patch.yml`、`P/dsh-hmr/src/index.ts`（`runExclusive`、`reconcileProfile`）、`P/dsh-web-app/cordis.patch.yml`、`P/dsh-client-hmr/src/index.ts` 与 `src/client/index.ts`
- CLI：`P/dsh/src/args.ts`（plugin 透传、desktop profile 拒绝）、`P/dsh/src/plugin.ts`（`runPlugin`、desktop 初始化约束）
