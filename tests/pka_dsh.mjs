#!/usr/bin/env node
/**
 * PK-A read-only probe for the installed DeepSeek Harness (DSH) 0.3.0-rc.5 or 0.4.0-rc.1 app.asar.
 *
 * Usage:
 *   node tests/pka_dsh.mjs <path-to-app.asar> [--json]
 *
 * The probe only opens the archive for reading. It does not start DSH, execute plugin code,
 * call a model, use the desktop UI, read a profile, use the network, or write any file.
 * All evidence paths in the report are archive-relative.
 */
import fs from 'node:fs'
import { pathToFileURL } from 'node:url'

export const EXPECTED_DSH_VERSION = '0.3.0-rc.5 or 0.4.0-rc.1'

const PKG = 'dsh/node_modules/@deepseek-ai/'
const SOURCES = {
  appManifest: 'package.json',
  runtimeManifest: 'dsh/package.json',
  cliManifest: `${PKG}dsh/package.json`,
  args: `${PKG}dsh/src/args.ts`,
  cliPlugin: `${PKG}dsh/src/plugin.ts`,
  manifestTypes: `${PKG}dsh-package-manifest/src/types.ts`,
  appBootProfile: `${PKG}dsh-app-boot/src/profile.ts`,
  bundlePlatform: `${PKG}dsh-app-boot/src/bundle-platform.ts`,
  managerIndex: `${PKG}dsh-plugin-manager/src/index.ts`,
  managerOperations: `${PKG}dsh-plugin-manager/src/operations.ts`,
  managerTools: `${PKG}dsh-plugin-manager/src/tools.ts`,
  managerTypes: `${PKG}dsh-plugin-manager/src/types.ts`,
  managerSpec: `${PKG}dsh-plugin-manager/src/install-spec.ts`,
  managerReadme: `${PKG}dsh-plugin-manager/README.md`,
  clientModulesIndex: `${PKG}dsh-client-modules/src/index.ts`,
  clientModulesManifest: `${PKG}dsh-client-modules/src/client/manifest.ts`,
  clientModulesReadme: `${PKG}dsh-client-modules/README.md`,
  clientUiManifest: `${PKG}dsh-client-ui-plugin-manager/package.json`,
  clientUiIndex: `${PKG}dsh-client-ui-plugin-manager/src/client/index.ts`,
  clientUiSlots: `${PKG}dsh-client-ui-plugin-manager/src/client/slot-contract.ts`,
  sidebarSlots: `${PKG}dsh-client-ui-sidebar/src/client/contract/slots.ts`,
  settingsSlots: `${PKG}dsh-client-ui-settings/src/client/contract/slots.ts`,
  localeClient: `${PKG}dsh-client-locale/src/client/index.ts`,
  localeSettings: `${PKG}dsh-client-locale/src/locale-settings.ts`,
  localeReadme: `${PKG}dsh-client-locale/README.md`,
  basePatch: `${PKG}dsh-base/cordis.patch.yml`,
  webPatch: `${PKG}dsh-web-app/cordis.patch.yml`,
  hmrIndex: `${PKG}dsh-hmr/src/index.ts`,
  clientHmrHost: `${PKG}dsh-client-hmr/src/index.ts`,
  clientHmrClient: `${PKG}dsh-client-hmr/src/client/index.ts`,
}

const EXPECTED_ACTIONS = [
  'list_plugins',
  'list_bundles',
  'set_plugin',
  'set_bundle',
  'install_bundle',
  'remove_bundle',
  'list_version_exemptions',
  'set_version_exemption',
]

function readExact(fd, buffer, offset, length, position) {
  let done = 0
  while (done < length) {
    const count = fs.readSync(fd, buffer, offset + done, length - done, position + done)
    if (count <= 0) throw new Error('unexpected end of ASAR archive')
    done += count
  }
}

/** Minimal read-only ASAR reader; supports packed files and leaves unpacked files unreadable. */
class AsarFile {
  constructor(filename) {
    this.fd = fs.openSync(filename, 'r')
    try {
      this.fileSize = fs.fstatSync(this.fd).size
      if (this.fileSize < 16) throw new Error('archive is too small to contain an ASAR header')
      const prefix = Buffer.alloc(16)
      readExact(this.fd, prefix, 0, prefix.length, 0)
      if (prefix.readUInt32LE(0) !== 4) throw new Error('unexpected ASAR header pickle prefix')
      this.headerPickleSize = prefix.readUInt32LE(4)
      const payloadSize = prefix.readUInt32LE(8)
      this.jsonSize = prefix.readUInt32LE(12)
      if (payloadSize + 4 !== this.headerPickleSize) throw new Error('unexpected ASAR header pickle dimensions')
      if (this.jsonSize > this.headerPickleSize - 8) throw new Error('ASAR JSON header exceeds its pickle')
      this.dataOffset = 8 + this.headerPickleSize
      if (this.dataOffset > this.fileSize) throw new Error('ASAR data offset lies past end of archive')
      const headerPickle = Buffer.alloc(this.headerPickleSize)
      readExact(this.fd, headerPickle, 0, this.headerPickleSize, 8)
      const headerText = headerPickle.subarray(8, 8 + this.jsonSize).toString('utf8')
      this.header = JSON.parse(headerText)
      if (this.header === null || typeof this.header !== 'object' || this.header.files === null || typeof this.header.files !== 'object') {
        throw new Error('ASAR header has no files map')
      }
    } catch (error) {
      fs.closeSync(this.fd)
      this.fd = undefined
      throw error
    }
  }

  entry(innerPath) {
    let node = this.header
    for (const part of innerPath.split('/').filter(Boolean)) {
      if (part === '.' || part === '..' || node.files === undefined || !Object.hasOwn(node.files, part)) {
        throw new Error(`missing archive entry: ${innerPath}`)
      }
      node = node.files[part]
    }
    return node
  }

  readText(innerPath) {
    const entry = this.entry(innerPath)
    if (entry.files !== undefined) throw new Error(`archive entry is a directory: ${innerPath}`)
    if (entry.unpacked === true) throw new Error(`archive entry is unpacked (not readable through the ASAR index): ${innerPath}`)
    const offset = Number(entry.offset)
    const size = Number(entry.size)
    if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(size) || offset < 0 || size < 0) {
      throw new Error(`bad file extent in archive entry: ${innerPath}`)
    }
    if (this.dataOffset + offset + size > this.fileSize) throw new Error(`archive entry lies past end of file: ${innerPath}`)
    const bytes = Buffer.alloc(size)
    readExact(this.fd, bytes, 0, size, this.dataOffset + offset)
    return bytes.toString('utf8')
  }

  close() {
    if (this.fd !== undefined) {
      fs.closeSync(this.fd)
      this.fd = undefined
    }
  }
}

function normalized(text) {
  return text.replace(/\r\n?/g, '\n')
}

function collapsed(text) {
  return normalized(text).replace(/\s+/g, ' ').trim()
}

function fail(message) {
  throw new Error(message)
}

function expectContains(text, needle, source, { whitespace = false } = {}) {
  const haystack = whitespace ? collapsed(text) : normalized(text)
  const wanted = whitespace ? collapsed(needle) : normalized(needle)
  if (!haystack.includes(wanted)) fail(`missing ${JSON.stringify(needle)} in ${source}`)
}

function expectAll(archive, source, needles, { whitespace = false } = {}) {
  const text = archive.readText(source)
  for (const needle of needles) expectContains(text, needle, source, { whitespace })
  return text
}

function interfaceBlock(text, name) {
  const start = text.indexOf(`export interface ${name} {`)
  if (start < 0) fail(`missing interface ${name}`)
  let depth = 0
  let bodyStarted = false
  for (let i = start; i < text.length; i += 1) {
    if (text[i] === '{') {
      depth += 1
      bodyStarted = true
    } else if (text[i] === '}') {
      depth -= 1
      if (bodyStarted && depth === 0) return text.slice(start, i + 1)
    }
  }
  fail(`unterminated interface ${name}`)
}

function quotedStrings(fragment) {
  return [...fragment.matchAll(/'([^']+)'/g)].map(match => match[1])
}

function parseToolActions(toolsSource) {
  const match = /action:\s*\{[^}]*enum:\s*\[([^\]]+)\][^}]*\}/s.exec(toolsSource)
  if (match === null) fail('could not locate plugin_manager action enum')
  return quotedStrings(match[1])
}

function parseBuiltInLocales(settingsSource, clientSource) {
  const baselineMatch = /export const LOCALE_IDS = \[([^\]]+)\] as const/.exec(settingsSource)
  if (baselineMatch === null) fail('could not locate LOCALE_IDS')
  const baseline = quotedStrings(baselineMatch[1])
  const added = [...clientSource.matchAll(/\[\s*'([a-z]{2})'\s*,\s*'[^']+'\s*\]/g)].map(match => match[1])
  return [...new Set([...baseline, ...added])]
}

function makeFacts(archive, actions, locales) {
  const clientUi = JSON.parse(archive.readText(SOURCES.clientUiManifest))
  return {
    archive: {
      desktopVersion: JSON.parse(archive.readText(SOURCES.appManifest)).version,
      runtimeVersion: JSON.parse(archive.readText(SOURCES.runtimeManifest)).version,
      cliVersion: JSON.parse(archive.readText(SOURCES.cliManifest)).version,
    },
    install: {
      pluginManagerService: 'ctx.pluginManager',
      agentTool: 'plugin_manager',
      toolActions: actions,
      specKinds: ['registry', 'path', 'tarball', 'git'],
      guiEntry: 'Plugins sidebar page -> Add plugin',
      offlineFlagOnInstallBundle: false,
      installMechanism: 'pnpm add <spec>',
    },
    registration: {
      bundleField: 'dsh.bundle.patch',
      clientField: 'dsh.client',
      clientPlatform: clientUi.dsh.client.platform,
      clientExport: clientUi.exports['./client'],
      bundleDependencyFields: ['dependencies', 'optionalDependencies'],
      cordisServiceInjection: 'export const inject = [...] or static inject',
      clientManifestInject: 'package-row arrival/composition edges; not Cordis service injection',
    },
    gui: {
      webClientSlots: [
        'sidebar.panellist',
        'main',
        'sidebar.settings',
        'settings.section',
        'settings.section.view',
        'settings.general.item',
        'plugins.add.actions',
        'plugins.tab',
        'plugins.bundle.config',
        'plugins.row.config',
        'plugins.item',
        'plugins.detail.section',
      ],
    },
    locale: {
      builtInIds: locales,
      userEntry: 'Settings -> General -> Language (settings.general.item id=language)',
      persistedField: 'locale.preference',
      hostSettingNamespace: 'locale',
      clientApi: 'locale.register / locale.addLanguage / locale.bind / locale.setLocale / locale/change',
    },
    reload: {
      hostRow: 'hmr (@deepseek-ai/dsh-hmr)',
      clientRow: 'client-hmr (@deepseek-ai/dsh-client-hmr)',
      profileReload: 'PluginManager.setPluginEnabled -> writePluginEnabled -> reload -> ctx.hmr.reconcileProfile',
      sameVersionRecompose: 'setPluginEnabled(entryId, true)',
      pluginManagerReloadAction: false,
      browserListRefreshIsHostReload: false,
    },
  }
}

/**
 * Run the read-only probe against an installed app.asar path and return a structured report.
 * @param {string} archivePath - filesystem path to the installed app.asar.
 */
export function probeDshAsar(archivePath) {
  const archive = new AsarFile(archivePath)
  const checks = []
  const observations = { host: { platform: process.platform, arch: process.arch } }
  const run = (id, detail, fn) => {
    try {
      const result = fn()
      checks.push({ id, ok: true, detail: result ?? detail })
      return result
    } catch (error) {
      checks.push({ id, ok: false, detail, error: error instanceof Error ? error.message : String(error) })
      return undefined
    }
  }

  try {
    let actions = undefined
    let locales = undefined

    run('app-version', 'installed Desktop app manifest identifies the target version', () => {
      const manifest = JSON.parse(archive.readText(SOURCES.appManifest))
      observations.desktop = { name: manifest.name, version: manifest.version, buildCommit: manifest.dshBuildCommit }
      if (manifest.name !== '@deepseek-ai/dsh-desktop') fail(`unexpected app package ${manifest.name}`)
      if (!['0.3.0-rc.5', '0.4.0-rc.1'].includes(manifest.version)) fail(`expected ${EXPECTED_DSH_VERSION}, got ${manifest.version}`)
      return `${manifest.name} ${manifest.version}`
    })

    run('runtime-version', 'runtime and CLI manifests both identify the target version', () => {
      const runtime = JSON.parse(archive.readText(SOURCES.runtimeManifest))
      const cli = JSON.parse(archive.readText(SOURCES.cliManifest))
      observations.runtime = { name: runtime.name, version: runtime.version }
      observations.cli = { name: cli.name, version: cli.version, nodeEngines: cli.engines?.node, bin: cli.bin }
      if (runtime.name !== '@deepseek-ai/dsh-desktop-runtime') fail(`unexpected runtime package ${runtime.name}`)
      if (cli.name !== '@deepseek-ai/dsh') fail(`unexpected CLI package ${cli.name}`)
      if (runtime.version !== observations.desktop.version || cli.version !== observations.desktop.version) {
        fail(`runtime/CLI version mismatch: ${runtime.version}/${cli.version}`)
      }
      if (cli.bin?.dsh !== 'lib/bin.js') fail('unexpected CLI bin')
      return `runtime ${runtime.version}; CLI ${cli.version}; bin ${cli.bin.dsh}`
    })

    run('windows-x64-host', 'probe host is Windows x64', () => {
      if (process.platform !== 'win32' || process.arch !== 'x64') {
        fail(`expected win32/x64, got ${process.platform}/${process.arch}`)
      }
      return `${process.platform}/${process.arch}`
    })

    run('bundle-and-client-manifest', 'public package manifest declares bundle and browser-client faces', () => {
      expectAll(archive, SOURCES.manifestTypes, [
        'export interface DshBundleManifest',
        'patch: string | string[]',
        'platforms?: string[]',
        'listedByDefault?: boolean',
        'export interface DshClientManifest',
        'platform: string',
        'Informational package-name dependencies, not Cordis service injection.',
        'external?: string[]',
        'immediately?: boolean',
      ])
      const block = interfaceBlock(archive.readText(SOURCES.manifestTypes), 'DshBundleManifest')
      if (/\barch\b/i.test(block)) fail('DshBundleManifest unexpectedly has an arch field')
      return 'dsh.bundle.patch/platforms/listedByDefault; dsh.client.platform/inject/external/immediately'
    })

    run('platform-gate-os-only', 'bundle platform admission consumes process.platform, not a bundle arch field', () => {
      expectAll(archive, SOURCES.bundlePlatform, [
        'export function assertBundlePlatform(platforms: unknown, platform: string',
        'platforms.includes(platform)',
        'Node platform names or wsl',
      ])
      return 'dsh.bundle.platforms supports Node platform values/wsl; no bundle arch declaration'
    })

    run('bundle-row-dependency-binding', 'bundle-declared dependencies bind bare package plugin rows', () => {
      expectAll(archive, SOURCES.appBootProfile, [
        'function mergeBundlePlugins(profile: Profile)',
        'const declared = { ...manifest.optionalDependencies, ...manifest.dependencies }',
        'for (const name of insertedPackageNames(layer.patches))',
        'A name the bundle does not declare, or declares only as a peer or a development',
        'dependency, is not bound by that bundle',
        'bundleDir: layer.packageDir',
      ], { whitespace: true })
      return 'dependencies/optionalDependencies bind inserted bare-package rows to the first selected bundle'
    })

    run('plugin-manager-service', 'Host PluginManager service exposes install/toggle/remove/inspect/update methods', () => {
      const text = expectAll(archive, SOURCES.managerIndex, [
        'export class PluginManager extends TypertRemoteService',
        "static inject = ['loader', 'profileContext']",
        'async inspect(spec: string, options?: InspectOptions, signal?: AbortSignal): Promise<PluginSpecInspection>',
        'listBundles(options?: ListBundlesOptions): Promise<BundleInfo[]>',
        'async listPlugins(): Promise<PluginInfo[]>',
        'installBundle(spec: string, options?: InstallBundleOptions): Promise<ChangeResult>',
        'setPluginEnabled(id: PluginEntryId, enabled: boolean): Promise<ChangeResult>',
        'setBundleEnabled(name: string, enabled: boolean): Promise<ChangeResult>',
        'removeBundle(name: string): Promise<ChangeResult>',
        'async updateBundle(name: string, version: string',
        'async waitForInstall(requestId: PluginInstallRequestId): Promise<ChangeResult | null>',
        'async cancelInstall(requestId: PluginInstallRequestId): Promise<PluginInstallCancellation>',
      ], { whitespace: true })
      if (!text.includes('@Remote')) fail('PluginManager methods are not annotated for Remote exposure')
      return 'ctx.pluginManager: inspect/list/install/remove/enable/update/waitForInstall/cancelInstall'
    })

    run('install-through-pnpm', 'installation and removal delegate to pnpm add/remove', () => {
      expectAll(archive, SOURCES.managerIndex, [
        "this.runPnpm(\n            ['add', installSpec, ...options?.saveExact === true ? ['--save-exact'] : [], ...registryArguments(registry)],",
      ], { whitespace: true })
      expectAll(archive, SOURCES.managerIndex, ["this.runPnpm(['remove', name"], { whitespace: true })
      expectAll(archive, SOURCES.managerOperations, [
        "const child = execa(options.command ?? 'pnpm'",
        'export async function runPluginCommand(',
        'export function anchorPathSpec(argument: string, cwd: string): string',
      ], { whitespace: true })
      return 'installBundle -> pnpm add <spec>; removeBundle -> pnpm remove <name>'
    })

    run('install-spec-forms', 'install specs accept registry, absolute local path, tarball and git forms', () => {
      expectAll(archive, SOURCES.managerSpec, [
        'export type ParsedInstallSpec =',
        "readonly kind: 'registry'",
        "readonly kind: 'path'",
        "readonly kind: 'tarball'",
        "readonly kind: 'git'",
        "const path = spec.replace(/^(?:file|link):/, '')",
        "if (!isAbsolute(path)) throw invalid(spec, 'a local path must be absolute')",
        'TARBALL_SPEC.test(path)',
        'GIT_SHORTHAND.test(spec) || GIT_URL.test(spec) || HOSTED_REPOSITORY_URL.test(spec)',
      ])
      return 'ParsedInstallSpec: registry | path (absolute, file:/link:) | tarball | git'
    })

    run('install-options-no-offline-flag', 'InstallBundleOptions has no offline mode field', () => {
      const types = archive.readText(SOURCES.managerTypes)
      const block = interfaceBlock(types, 'InstallBundleOptions')
      for (const field of ['enabled?', 'saveExact?', 'requestId?', 'approvedBuilds?', 'registry?', 'expected?']) {
        expectContains(block, field, 'InstallBundleOptions')
      }
      if (/\boffline\b/i.test(block)) fail('InstallBundleOptions unexpectedly has an offline field')
      return 'fields enabled/saveExact/requestId/approvedBuilds/registry/expected; no offline option'
    })

    run('plugin-manager-tool', 'agent tool plugin_manager exposes the documented eight actions and full-access gate', () => {
      const tools = expectAll(archive, SOURCES.managerTools, [
        "name: 'plugin_manager'",
        "export const inject = ['tools', 'pluginManager', 'sandboxPolicy']",
        "requestedMode: 'danger-full-access'",
        'await approveEscalation({',
      ], { whitespace: true })
      actions = parseToolActions(tools)
      for (const action of EXPECTED_ACTIONS) {
        if (!actions.includes(action)) fail(`plugin_manager action missing: ${action}`)
      }
      if (actions.length !== EXPECTED_ACTIONS.length) fail(`plugin_manager action count differs: ${actions.join(', ')}`)
      if (actions.includes('reload')) fail('unexpected plugin_manager reload action')
      return `actions: ${actions.join(', ')}; no reload action`
    })

    run('bundle-only-management', 'management install refuses packages without dsh.bundle', () => {
      expectAll(archive, SOURCES.managerIndex, [
        "if (manifest?.dsh?.bundle === undefined) throw new ManagementFailure('not-bundle')",
      ], { whitespace: true })
      expectAll(archive, SOURCES.managerTools, ["'not-bundle': 'The package declares no dsh.bundle"])
      return "non-bundle packages fail with error code 'not-bundle'"
    })

    run('desktop-profile-cli-gate', 'ordinary CLI rejects the reserved desktop profile; Desktop carrier owns that profile', () => {
      expectAll(archive, SOURCES.args, [
        'function rejectElectronProfile',
        'error: profile "desktop" is managed exclusively by the Electron application',
        'if (!manageDesktopProfile) rejectElectronProfile(plugin, options.profile)',
        'pnpm arguments, forwarded verbatim',
      ])
      expectAll(archive, SOURCES.cliPlugin, [
        'function requireDesktopProfile',
        'Open DeepSeek Harness Desktop once to initialize its profile, then fully quit it before running dsh plugin --profile desktop.',
        'return runProfilePnpm(context, args, options)',
      ], { whitespace: true })
      return 'CLI forwards pnpm args for managed profiles; desktop profile is reserved and gated'
    })

    run('client-declaration-and-web-roster', 'dsh.client web declaration becomes a browser row via a bare package Loader row', () => {
      expectAll(archive, SOURCES.clientModulesIndex, [
        'private resolveMeta(loaderName: string, baseUrl: string): ResolvedPkgMeta | null',
        'parseDshClient(',
        "if (decl === undefined || decl.platform !== 'web') return null",
        'declares dsh.client but exports no "./client" bundle',
        'subpath entries',
        'not a client row',
      ], { whitespace: true })
      const parser = observations.desktop.version === '0.4.0-rc.1'
        ? PKG + 'dsh-client-modules/src/protocol.ts'
        : SOURCES.clientModulesManifest
      expectAll(archive, parser, [
        'export function parseDshClient(pkgName: string, value: unknown): DshClientManifest | undefined',
        "dsh.client.platform must be a string",
        'dsh.client.inject',
        'dsh.client.external',
        'dsh.client.immediately',
      ], { whitespace: true })
      const manifest = JSON.parse(archive.readText(SOURCES.clientUiManifest))
      if (manifest.dsh?.client?.platform !== 'web') fail('official plugin-manager client is not a web client')
      if (manifest.exports?.['./client'] === undefined) fail('official plugin-manager client exports no ./client')
      if (manifest.exports?.['./locale/*.json'] === undefined) fail('official client exports no locale resources')
      return 'package root row + dsh.client.platform=web + exports["./client"]; subpath rows are not client rows'
    })

    run('plugins-page-slots', 'Plugins page registers sidebar/main entries and publishes management slots', () => {
      expectAll(archive, SOURCES.clientUiIndex, [
        "export const PANEL_ID = 'plugins' as MainPanelId",
        "ctx.slots.inject('main'",
        "ctx.slots.inject('sidebar.panellist'",
        "'plugins.add.actions'",
        "'plugins.tab'",
        "'plugins.bundle.config'",
        "'plugins.row.config'",
        "'plugins.item'",
        "'plugins.detail.section'",
      ], { whitespace: true })
      expectAll(archive, SOURCES.clientUiSlots, [
        "'plugins.add.actions'",
        "'plugins.tab'",
        "'plugins.bundle.activation'",
        "'plugins.bundle.config'",
        "'plugins.row.config'",
        "'plugins.item'",
        "'plugins.detail.actions'",
        "'plugins.detail.badge'",
        "'plugins.detail.section'",
      ])
      return 'Plugins page uses sidebar.panellist + main; plugin tabs/config/detail slots are declared'
    })

    run('shell-and-settings-slots', 'sidebar and settings expose supported GUI registration points', () => {
      expectAll(archive, SOURCES.sidebarSlots, [
        "'sidebar.panellist': { kind: 'list'; scope: 'root'",
        "'sidebar.settings': { kind: 'single'; scope: 'root'",
        "'sidebar.footer.action': { kind: 'list'; scope: 'root'",
      ])
      expectAll(archive, SOURCES.settingsSlots, [
        "'settings.section': { kind: 'list'; scope: 'root'",
        "'settings.section.view'",
        "'settings.general.item': { kind: 'list'; scope: 'root'",
        "'settings.general.group': { kind: 'list'; scope: 'root'",
      ])
      return 'sidebar.panellist/main; settings.section/view; settings.general.item/group'
    })

    run('locale-builtins-and-entry', 'eight built-in UI locales and Settings Language row are present', () => {
      const settingsSource = archive.readText(SOURCES.localeSettings)
      const clientSource = expectAll(archive, SOURCES.localeClient, [
        "const locale = new LocaleRuntime(ctx, host, bootstrap)",
        "locale.register(COMMON_NS, { zh, en, ja, es, fr, de, ru, pt })",
        "ctx.slots.inject('settings.general.item'",
        "id: 'language'",
        "setLocale(id: string): void",
        "this.host?.set(LOCALE_PREFERENCE_FIELD, match.id)",
        "ctx.slots.installLocale(locale)",
      ], { whitespace: true })
      expectAll(archive, SOURCES.localeSettings, [
        "export const LOCALE_SETTINGS_NAMESPACE = 'locale'",
        "export const LOCALE_PREFERENCE_FIELD = 'preference'",
        "export const LOCALE_IDS = ['zh', 'en'] as const",
      ])
      locales = parseBuiltInLocales(settingsSource, clientSource)
      const expected = ['zh', 'en', 'ja', 'es', 'fr', 'de', 'ru', 'pt']
      for (const id of expected) if (!locales.includes(id)) fail(`built-in locale missing: ${id}`)
      if (locales.length !== expected.length) fail(`unexpected built-in locale set: ${locales.join(', ')}`)
      return `built-ins: ${locales.join(', ')}; settings.general.item id=language; locale.preference`
    })

    run('locale-switch-is-live', 'locale switches immediately and slot-rendered copy follows without page reload', () => {
      expectAll(archive, SOURCES.localeReadme, [
        'User selections take effect immediately',
        'slot-rendered copy updates without a reload',
        'both baseline locales (`zh` and `en`)',
      ], { whitespace: true })
      expectAll(archive, SOURCES.localeClient, [
        "if (localeChanged) this.ctx.emit('locale/change', this.snapshot)",
        'ctx.on(\'locale/change\'',
      ], { whitespace: true })
      return 'locale/change event + slots locale seat; slot-rendered text updates live'
    })

    run('host-hmr-profile', 'base profile ships the Host HMR row with profile reloads enabled', () => {
      expectAll(archive, SOURCES.basePatch, [
        '- id: hmr',
        "name: '@deepseek-ai/dsh-hmr'",
        'root: []',
      ], { whitespace: true })
      expectAll(archive, SOURCES.hmrIndex, [
        'runExclusive<T>(operation: () => Promise<T>): Promise<T>',
        'async reconcileProfile(requiredIds: readonly string[] = []): Promise<ProfileReconciliation>',
        'HMR profile reconciliation must run inside runExclusive',
      ], { whitespace: true })
      return 'hmr row present; default root: [] reloads profile/config, not source roots until configured'
    })

    run('host-reload-entry', 'PluginManager toggling is the supported profile recomposition entry', () => {
      expectAll(archive, SOURCES.managerIndex, [
        'Object.assign(result, await this.reload(enabled ? [row.patchId] : []))',
        'const { warnings, pending, restartReason } = await hmr.reconcileProfile(requiredIds)',
        'return hmr === undefined ? apply() : hmr.runExclusive(apply)',
        'if (this.ownerContext.get(\'hmr\') === undefined)',
      ], { whitespace: true })
      return 'setPluginEnabled -> writePluginEnabled -> reload -> hmr.reconcileProfile; re-enable is same-version recompose'
    })

    run('client-hmr-stream', 'web profile mounts client-hmr and browser reloads through pluginEvents/follow', () => {
      expectAll(archive, SOURCES.webPatch, [
        '- id: client-hmr',
        "name: '@deepseek-ai/dsh-client-hmr'",
      ], { whitespace: true })
      expectAll(archive, SOURCES.clientHmrHost, ['ctx.clientModules.rebuilt(id)'])
      expectAll(archive, SOURCES.clientHmrClient, [
        "'pluginEvents/follow'",
        "case 'rebuilt':",
        'entries.reload(frame.id, frame.rev)',
      ], { whitespace: true })
      return 'client-hmr row -> pluginEvents/follow -> rebuilt -> client entry reload'
    })

    const passed = checks.filter(check => check.ok).length
    const ok = passed === checks.length
    return {
      tool: 'pka_dsh',
      readOnly: true,
      expectedDshVersion: EXPECTED_DSH_VERSION,
      observations,
      checks,
      passed,
      total: checks.length,
      ok,
      facts: ok ? makeFacts(archive, actions ?? EXPECTED_ACTIONS, locales ?? []) : undefined,
    }
  } finally {
    archive.close()
  }
}

function printHuman(report) {
  console.log(`PK-A DSH read-only probe (target ${report.expectedDshVersion})`)
  console.log(`host: ${report.observations.host.platform}/${report.observations.host.arch}`)
  for (const check of report.checks) {
    const status = check.ok ? 'PASS' : 'FAIL'
    console.log(`[${status}] ${check.id}: ${check.ok ? check.detail : check.error}`)
  }
  console.log(`${report.passed}/${report.total} checks passed`)
  if (report.facts !== undefined) {
    console.log('Facts:')
    console.log(`  install: ${report.facts.install.guiEntry}; service ${report.facts.install.pluginManagerService}; tool ${report.facts.install.agentTool}`)
    console.log(`  registration: ${report.facts.registration.bundleField} + ${report.facts.registration.clientField}; client ${report.facts.registration.clientPlatform}`)
    console.log(`  locale: ${report.facts.locale.builtInIds.join(', ')}; ${report.facts.locale.userEntry}`)
    console.log(`  reload: ${report.facts.reload.hostRow} / ${report.facts.reload.clientRow}; no plugin_manager reload action`)
  }
}

export function main(argv = process.argv.slice(2)) {
  const json = argv.includes('--json')
  const positional = argv.filter(argument => argument !== '--json')
  if (positional.length !== 1 || positional[0].startsWith('--')) {
    console.error('usage: node tests/pka_dsh.mjs <path-to-app.asar> [--json]')
    return 2
  }
  let report
  try {
    report = probeDshAsar(positional[0])
  } catch (error) {
    console.error(`probe could not read archive: ${error instanceof Error ? error.message : String(error)}`)
    return 2
  }
  if (json) console.log(JSON.stringify(report, null, 2))
  else printHuman(report)
  return report.ok ? 0 : 1
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main()
}
