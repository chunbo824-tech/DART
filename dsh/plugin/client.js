window.__ModuleLoader__.load({
  id:'dsh-dart-manager',
  factory(require){
    const React=require('react'), h=React.createElement, use=React.useState
    const panelBuild='dart-r7'
    const componentsReady=list=>Array.isArray(list)&&list.length===2&&
      ['bridge','quota'].every(kind=>list.some(c=>c.kind===kind&&c.ok===true))
    function readyForProjects(info){
      const svc=info.health?.service
      return info.panelBuild===panelBuild&&!info.restartRequired&&!info.installing&&!info.checkFailed&&
        !!info.targetRuntime&&info.active===info.targetRuntime&&info.health?.runtime?.state==='installed'&&
        svc?.state==='running'&&svc.stage==='worker'&&!svc.stale&&svc.pid>0&&svc.time>0&&
        Math.abs(Date.now()-svc.time*1000)<30000&&componentsReady(info.companions)
    }
    const locate=el=>{
      if(!el)return
      el.scrollIntoView({block:'nearest',behavior:'instant'})
      el.focus({preventScroll:true})
    }
    const bridge=async payload=>{
      if(!['overview','companions','inspect','preview'].includes(payload.action)){
        const info=await bridge({action:'overview'})
        if(info?.panelBuild!==panelBuild||info.restartRequired)throw Error('RESTART_DSH')
      }
      const resp=await fetch('api/dart-manager',{method:'POST',cache:'no-store',
        headers:{'content-type':'application/json','x-dart-panel':'1','x-dart-build':panelBuild},body:JSON.stringify(payload)})
      const data=await resp.json()
      if(!resp.ok||data.error)throw Error(data.error||'REQUEST_FAILED')
      return data.result
    }
    let host
    function Panel({settings=false}){
      const [lang,language]=use(()=>localStorage.getItem('dart.ui')||(/zh/i.test(navigator.language)?'zh':'en'))
      const t=(zh,en)=>lang==='zh'?zh:en
      const [page,tab]=use(settings?0:1), [info,set]=use({}),[form,change]=use({}),[selected,select]=use(null)
      const [preview,show]=use(null),[busy,wait]=use(''),[note,say]=use(''),[problem,error]=use('')
      const [ask,confirm]=use(null)
      const [reviewText,writeReview]=use(''),[reviewDone,doneReview]=use(null)
      const restart=t('DART 面板和后台版本不一致。请从应用菜单退出 DSH 并重新打开，然后刷新。','DART panel and backend differ. Quit DSH from the app menu, reopen it, then refresh.')
      const requests=React.useRef({epoch:0,polling:false})
      const update=async()=>set(await bridge({action:'overview'}))
      React.useEffect(()=>{writeReview('');doneReview(null)},[selected?.id])
      React.useEffect(()=>{writeReview('')},[selected?.review?.candidateId])
      // A late read must not replace a newer selection, decision or confirmation.
      async function refresh(mode='manual'){
        const background=mode==='poll',r=requests.current
        if(busy||ask||(background&&r.polling))return
        const epoch=++r.epoch
        if(background)r.polling=true
        else{wait('refresh');error('')}
        try{
          const next=await bridge({action:'overview'})
          if(r.epoch!==epoch)return
          set(next)
          if(mode==='open'&&readyForProjects(next))openProjects(next)
          if(settings||!selected)return
          const binding=next.projects?.find(b=>b.id===selected.id)
          if(!binding){
            if(Array.isArray(next.projects)||!next.active){
              select(null);show(null);change({newProject:true});tab(1)
            }
            throw Error('SELECT_PROJECT')
          }
          // The run identifier stays constant as individual Hook events arrive.
          if(background&&!binding.active&&!selected.active&&!!binding.paused===!!selected.paused)return
          const detail=await bridge({action:'inspect',id:selected.id})
          if(r.epoch!==epoch)return
          if(detail?.id!==selected.id)throw Error('SELECT_PROJECT')
          select(detail)
        }catch(e){
          if(r.epoch!==epoch)return
          if(settings)set(previous=>({...previous,checkFailed:true}))
          if(!background||e.message==='SELECT_PROJECT')error(e.message)
        }finally{
          if(background)r.polling=false
          else wait('')
        }
      }
      React.useEffect(()=>{refresh('initial');return ()=>{requests.current.epoch++}},[])
      React.useEffect(()=>{
        if((!info.active&&!settings)||busy||ask)return
        const id=setInterval(()=>refresh('poll'),12000)
        return ()=>clearInterval(id)
      },[info.active,busy,ask,selected])
      const openProjects=next=>{
        sessionStorage.setItem('dart.open','1')
        const bundled=next.companions?.some(c=>c.kind==='bridge'&&c.state==='bundled')
        host.layout.selectPanel(bundled?'dsh-subagent-bridge':'dart-projects')
        window.dispatchEvent(new Event('dart:projects'))
      }
      async function initialize(){
        await bridge({action:'verify'})
        let next=await bridge({action:'overview'})
        if(['stopped','failed','stale'].includes(next.health.service.state))
          await bridge({action:'start',confirm:true})
        for(let i=0;i<120;i++){
          await new Promise(ok=>setTimeout(ok,1500))
          next=await bridge({action:'overview'})
          set(next)
          if(next.health.service.state==='failed')break
          if(readyForProjects(next)){
            openProjects(next)
            return
          }
        }
        throw Error('NOT_READY')
      }
      async function choose(){
        try{
          const root=await host.uiWorkspace.pickDirectory()
          if(root)change({root})
        }catch{error('PICKER')}
      }
      const tips={EXPLICIT_PLAN:t('检测到 plan.v1.json，请通过高级选项导入计划，避免自动启动未经确认的任务。','Use advanced import for existing plan.v1.json. Auto-start is disabled for custom plans.'),
        NOT_READY:t('服务未就绪，请查看运行环境，修复后点击前往项目管理。','Service not ready. Check Runtime and retry.'),
        PICKER:t('无法使用目录选择器，请粘贴完整路径。','Picker unavailable. Paste the full path.'),
        RESTART_DSH:restart,CONFIRM:restart,
        COMPONENT_CONFLICT:t('请处理下方组件冲突，再刷新。','Resolve component conflicts below and refresh.'),
        BUSY:t('请先停止服务，移除接入并完成活动任务。','Stop the service, disconnect hooks and settle open tasks.'),
        FILE:t('请使用本地 .dartpack 文件的完整路径。','Enter a full local path to the .dartpack file.'),
        CONFIG_CHANGED:t('配置已变化，请重新预览。','Configuration changed. Preview again.'),
        USER_MODIFIED:t('原有配置已修改，停止写入。请核对备份。','User edits detected. Review your backups before changing hooks.'),
        SIGNATURE:t('签名无效，请重新获取官方包。','Signature invalid. Obtain a new release.'),
        OWNER_REQUIRED:t('需在本机 DSH 所有者窗口操作。','Use the local DSH owner window.'),
        INSTALL_LOCK:t('另一个操作尚未结束。异常退出后请参考故障排查。','Another operation holds the lock. After a crash see troubleshooting.'),
        CONTROL_BUSY:t('后台正在同步。请稍后刷新账本，核对任务状态。','The worker is syncing. Refresh the ledger shortly and check the task status.'),
        SELECT_READY_7200:t('请选择 7200 秒且状态为 ready 的任务。','Choose a ready task with a 7200-second timeout.'),
        FileNotFoundError:t('请检查路径和任务要求的输出文件。','Check the paths and required task outputs.'),
        PLAN_ID_REQUIRED:t('请核对现有账本的项目 ID 和计划版本。','Check project ID and plan version against the ledger.'),
        RUNTIME:t('运行时控制命令失败，请校验安装并导出诊断；勿删除账本或 PID 文件。','The runtime control command failed. Verify the installation and export diagnostics; do not delete ledgers or PID files.'),
        INSTALL_FIRST:t('请先在“初始化”手动安装运行时，再校验安装。','Install the runtime manually under Setup first, then verify it.'),
        NO_ROLLBACK:t('没有可回切的已验签上一版；请保留当前版本或手动重新安装。','No previous signed version is available. Keep the current version or install manually.'),
        PREVIEW_REQUIRED:t('配置已变化，请重新预览后再确认。','Preview the current configuration again before confirming.'),
        UNMANAGED_HOOK:t('发现未由 DART 管理的处理器，请先核对 hooks.json 和备份，勿覆盖。','Unowned handlers found. Review hooks.json and backups first; do not overwrite them.'),
        CODEX_HOME_CHANGED:t('Codex 配置目录已变化，请核对 hooks.json，再手动重新预览。','The Codex configuration directory changed. Review hooks.json and preview again manually.'),
        HOOK_PATH:t('hooks.json 路径不安全或含链接，请先手动核查该文件。','The hooks.json path is unsafe or linked. Inspect the file manually first.'),
        UNSUPPORTED_HOOKS:t('hooks.json 含不支持的字段，请手动核对后再预览。','hooks.json has unsupported fields. Review it before previewing again.'),
        READ_ONLY:t('外部账本为只读；请使用该项目的原应用写入，或手动绑定新项目。','The external ledger is read-only. Write with its owning application or bind a new project manually.'),
        CHECKPOINT:t('账本检查点无效，请导出诊断并先保留账本与备份；勿覆盖或删除。','The ledger checkpoint is invalid. Export diagnostics and preserve the ledger and backups; do not overwrite or delete them.'),
        PLAN_CHANGED:t('项目计划版本已变化，请重新核对项目；不会自动迁移或改写。','The project plan version changed. Review the project; it is not migrated or rewritten automatically.'),
        IDENTITY_CHANGED:t('项目目录或账本身份已变化，请停止操作并核对路径；勿自动重绑。','The project root or ledger identity changed. Stop and verify paths; do not rebind automatically.'),
        CACHE_CONFLICT:t('账本缓存与记录不一致，请保留现场并导出诊断。','Ledger cache and records disagree. Preserve the state and export diagnostics.'),
        SELECT_PROJECT:t('请先在“项目”选择项目，再执行该操作。','Select a project under Projects before running this action.'),
        ACTIVE_ATTEMPT:t('该项目有活动任务；请先完成手动同步、提交候选或结算过期，再重试。','This project has an active task. Sync, submit a candidate or settle expiry manually before retrying.'),
        NO_ATTEMPT:t('当前没有活动任务，请重新选择项目并开始两小时任务。','No active task. Select the project again and start a two-hour task.'),
        STALE_ATTEMPT:t('活动任务已变化，请刷新项目后重新操作。','The active task changed. Refresh the project and try again.'),
        EXPIRED:t('任务已到期，请手动结算过期并导出恢复文件；不会自动延长或重试。','The task expired. Settle expiry and export a recovery file manually; no extension or retry is automatic.'),
        NOT_DUE:t('任务尚未到期，请不要提前结算。','The task is not due yet. Do not settle it early.'),
        ATTEMPT_UNSETTLED:t('任务尚未结算，请刷新并核对账本后再操作。','The attempt is not settled. Refresh and verify the ledger before continuing.'),
        REVIEW_FIELDS:t('待验收候选信息不完整，请刷新项目后重新选择。','The candidate review details are incomplete. Refresh the project and select it again.'),
        REVIEW_DECISION:t('请选择批准或驳回。','Choose approve or reject.'),
        REVIEW_REASON_REQUIRED:t('请填写审核意见后再提交。','Enter a review comment before submitting.'),
        UNKNOWN_ACTION:t('当前运行时尚未支持该操作，请升级运行时后再试。','This operation is not supported by the current runtime. Update the runtime and try again.'),
        DOWNLOAD:t('下载失败或未使用 HTTPS，请检查网络后手动重试，或改用本地离线包完整路径。','Download failed or HTTPS was not used. Check the network and retry manually, or use a full local offline package path.'),
        DIGEST:t('包摘要不匹配，请停止并换取同版官方归档；勿跳过校验。','Package digest mismatch. Stop and obtain the matching official archive; do not skip verification.'),
        SIZE:t('包大小与清单不符，请核对同版官方归档或离线包。','Package size does not match the manifest. Verify the matching official release or offline file.'),
        SPACE:t('磁盘空间不足，请先释放空间后手动重试。','Insufficient disk space. Free space and retry manually.'),
        ARCHIVE:t('离线包结构无效，请换取同版官方归档。','The offline package archive is invalid. Obtain the matching official release.'),
        ARCHIVE_PATH:t('离线包含不安全路径，请停止使用并换取官方归档。','The offline package contains unsafe paths. Stop and obtain the official release.'),
        LOCAL_CHANGE:t('本地运行时文件已变化，请保留修改并手动重新安装或校验；不会自动覆盖。','Local runtime files changed. Preserve them and verify or reinstall manually; nothing is overwritten automatically.'),
        UNSAFE_PATH:t('运行时路径不安全或含链接，请停止操作并手动核对安装目录。','The runtime path is unsafe or linked. Stop and inspect the installation directory manually.'),
        LINK:t('检测到链接或目录重定向，请停止并核对本机路径；不会跟随处理。','A link or directory redirect was found. Stop and verify local paths; links are not followed.'),
        WINDOWS_X64:t('仅支持 Windows x64 用户级安装，请更换受支持的宿主。','Only Windows x64 per-user setup is supported. Use a supported host.'),
        LOCAL_PATH_REQUIRED:t('请输入本机盘符开头的绝对路径，勿使用网络路径或相对路径。','Enter a full local absolute path beginning with a drive letter; do not use network or relative paths.'),
        INVALID_PATH:t('路径不存在或类型不符，请核对后重试。','The path is missing or has the wrong type. Check it and retry.'),
        PRIVATE_DIRECTORY:t('不能绑定 DART、Codex 或 DSH 的私有目录，请选择独立项目根目录。','Do not bind private DART, Codex or DSH directories. Choose an independent project root.'),
        OVERLAPPING_PROJECT:t('项目目录与已有绑定重叠，请选择独立目录，勿自动解除已有绑定。','The project root overlaps another binding. Choose an independent directory; existing bindings are not removed automatically.'),
        LEDGER_OUTSIDE_PROJECT:t('账本必须位于所选项目根目录内，请核对后重试。','The ledger must be inside the selected project root. Check and retry.'),
        REVIEW_LEDGER:t('外部账本未通过只读校验，请先核对来源和完整性。','The external ledger did not pass read-only checks. Verify its origin and integrity first.'),
        CODEX_SESSION_REQUIRED:t('请输入有效的 Codex 线程 ID（字母、数字、点、下划线或连字符）。','Enter a valid Codex thread ID (letters, digits, dot, underscore or hyphen).'),
        WORKER_POLICY_REQUIRED:t('仅支持手动 Worker 的 ready 任务，请核对计划。','Only ready tasks with a manual worker are supported. Check the plan.'),
        PLAN_VERSION:t('新建账本仅支持计划版本 1，请核对 plan.v1.json。','New ledgers support plan version 1 only. Check plan.v1.json.'),
        PLAN_TOO_LARGE:t('计划文件过大，请手动核实来源与内容。','The plan file is too large. Verify its source and contents manually.'),
        OUTPUT_PATH:t('任务输出路径无效或越界，请核对计划声明的输出。','A task output path is invalid or outside the root. Check the declared outputs.'),
        PORTS:t('无法分配本机回环端口，请检查端口占用后手动重试，勿删除数据库。','Could not allocate local loopback ports. Check port usage and retry manually; do not delete the database.'),
        PG_ALREADY_RUNNING:t('专用数据库可能仍在运行，请先检查该进程与日志；不要接管未知实例或删除活动 PID 文件。','The dedicated database may still be running. Check its process and logs; do not take over unknown instances or delete active PID files.'),
        PG_IDENTITY:t('数据库进程身份校验失败，请停止并核对专用实例与日志；不要连接或接管未知数据库。','Database process identity check failed. Stop and inspect the dedicated instance and logs; do not connect to or take over an unknown database.'),
        SERVER_EXIT:t('Temporal 服务提前退出，请导出诊断并检查端口/日志后手动重启；勿删除数据库或 PID 文件。','The Temporal server exited early. Export diagnostics, check ports/logs and restart manually; do not delete the database or PID files.'),
        SERVER_START:t('Temporal 启动超时，请导出诊断并检查端口/日志后手动停止再启动。','Temporal startup timed out. Export diagnostics, check ports/logs, then stop and start manually.'),
        SERVICE_UNHEALTHY:t('服务健康检查失败，请检查本地进程/端口并导出诊断，再手动停止后启动。','Service health check failed. Check local processes/ports, export diagnostics, then stop and start manually.'),
        TEMPORAL_SDK:t('Temporal SDK 接口不兼容。请校验安装并升级运行时，反复重启不会修复。','Temporal SDK mismatch. Verify and update the runtime before restarting.'),
        NAMESPACE:t('Temporal 命名空间不可用，请导出诊断并检查服务日志后手动重启。','The Temporal namespace is unavailable. Export diagnostics, check service logs and restart manually.'),
        PG_SECRET_MISSING:t('数据库机密缺失，请停止并核对专用数据目录与备份；勿自动重建或删除。','Database secret is missing. Stop and inspect the dedicated data directory and backups; do not rebuild or delete automatically.'),
        PG_SECRET:t('数据库机密格式无效，请停止并从可信备份核对；勿自动覆盖。','The database secret format is invalid. Stop and verify against a trusted backup; do not overwrite automatically.'),
        TEMPORAL_SDK:t('Temporal SDK 调用不兼容或超时，请校验安装并导出诊断；勿删除数据库，必要时换取同版官方运行时。','A Temporal SDK call is incompatible or timed out. Verify the installation and export diagnostics; do not delete the database, and use the matching official runtime if needed.'),
        TEMPLATE:t('内置 Temporal 配置模板不匹配，请换取同版官方运行时并校验安装。','The bundled Temporal configuration template does not match. Obtain the matching official runtime and verify it.')
      }
      async function call(payload){
        requests.current.epoch++
        const action=payload.action
        wait(action);say('');error('');confirm(null)
        if(['inspect','candidate','begin','expire'].includes(action)){writeReview('');doneReview(null)}
        try{
          const result=await bridge(payload)
          if(['preview','enable','remove'].includes(action))show(result)
          if(['inspect','begin','expire','candidate','review'].includes(action)){select(result);tab(1)}
          if(action==='review'){writeReview('');doneReview({id:payload.id,task:payload.task,candidateId:payload.candidateId,decision:payload.decision,reason:payload.reason})}
          if(action==='bind'){
            select(await bridge({action:'inspect',id:result.id}))
            change({});localStorage.setItem('dart.selected',result.id)
            show(null);tab(result.readOnly?1:2)
          }
          if(action==='inspect'){localStorage.setItem('dart.selected',payload.id);change({})}
          if(action==='pause')select(result)
          if(action==='connect'){
            show(result)
          }
          if(action==='detach'||action==='delete'){localStorage.removeItem('dart.selected');select(null);change({newProject:true});tab(1)}
          if(action==='install'){tab(3);await initialize()}
          if(action==='uninstall'||action==='rollback'){select(null);show(null);tab(0)}
          say(action==='review'?(payload.decision==='approve'?t('已批准候选 ','Approved candidate '):t('已驳回候选 ','Rejected candidate '))+payload.candidateId+'\n'+t('审核意见：','Review comment: ')+payload.reason:
            result.path&&result.sha256?result.path+'\nSHA-256  '+result.sha256:
            action==='connect'?[
              t('Hook 已写入。','Hooks configured.'),
              result.desktop?.account==='login'?t('未检测到登录账号，请先在 Codex 登录。','Sign in to Codex first.'):null,
              result.desktop?.launch==='requested'?t('已请求 Codex 打开下方目录。请确认侧栏项目。','Requested that Codex open this folder. Check the sidebar.'):
              t('请在 Codex 添加或打开下方目录。','Open or add this folder in Codex.'),
              result.projectRoot,
              t('在设置 → Hooks 信任 8 条 DART 命令。仅信任目录还不够。然后在项目中新建对话。','Trust all eight DART commands in Settings → Hooks. Folder trust is separate. Start a new project chat.')
            ].filter(Boolean).join('\n'):
            action==='delete'?t('已删除项目账本。备份位置 ','Ledger deleted. Backup saved to ')+result.path:
            action==='backup'||action==='diagnostic'?result.path:
            action==='sync'?t('新增记录 ','New observations ')+result.added:
            action==='start'||action==='stop'?t('已请求；请求不等于已运行，请以健康状态/心跳为准并刷新。','Request sent; this does not mean running. Check health or the heartbeat and refresh.'):
            action==='verify'?('Python '+result.python+' · Temporal SDK '+result.sdk):
            action==='enable'?t('已写入。请在 Codex 中审核信任。','Written. Review trust in Codex.'):
            t('操作已完成','Done'))
          await update()
        }catch(e){error(e.message)}finally{wait('')}
      }
      const css='.dart-view{font:14px/1.58 system-ui,sans-serif;height:100%;overflow:auto;color:inherit;container-type:inline-size}.dart-view *{box-sizing:border-box}.dart-view main{max-width:820px;padding:22px;margin:auto}.dart-view h2,.dart-view h3{font:inherit;font-weight:650;margin:0 0 6px}.dart-view h2{font-size:23px;letter-spacing:1px}.dart-view h3{font-size:16px}.dart-view p{margin:5px 0 12px;opacity:.83;overflow-wrap:anywhere;white-space:pre-wrap}.dart-view .dr-flex{display:flex;flex-wrap:wrap;align-items:center;gap:8px}.dart-view button,.dart-view input,.dart-view select,.dart-view textarea{border:1px solid #82949c66;border-radius:8px;color:inherit;background:transparent;font:inherit;padding:7px 12px;max-width:100%}.dart-view button{cursor:pointer;overflow-wrap:anywhere}.dart-view button:hover{border-color:#14a595}.dart-view button:disabled{opacity:.42;cursor:default}.dart-view .dr-hot{background:#086e66;color:white;border-color:#086e66}.dart-view label{display:block;margin:12px 0}.dart-view input,.dart-view select,.dart-view textarea{display:block;width:100%;margin-top:5px}.dart-view textarea{resize:vertical;min-height:88px}.dart-view section{border:1px solid #8798a444;border-radius:14px;padding:18px;margin-top:16px}.dart-view .dr-band{background:#15998111;border-inline-start:3px solid #159981;padding:12px;margin:14px 0;overflow-wrap:anywhere;white-space:pre-wrap}.dart-view .dr-confirm{position:sticky;top:0;z-index:5;background:Canvas;color:CanvasText;border:2px solid #159981;box-shadow:0 8px 32px #0002}.dart-view :focus-visible{outline:2px solid #15ada2;outline-offset:2px}.dart-view small{letter-spacing:.04em}.dart-view .dr-bad{border-color:#e19039;background:#e1903915}.dart-view .dr-warn{border-color:#d69a25;background:#d69a2518}.dart-view .dr-pill{display:inline-block;border:1px solid currentColor;border-radius:999px;padding:1px 8px;font-size:12px;line-height:1.5}@container(max-width:420px){.dart-view main{padding:12px}.dart-view section{padding:12px}}'
      const p=x=>h('p',null,x),row=(...items)=>h('div',{className:'dr-flex'},...items)
      const section=(title,...kids)=>h('section',null,h('h3',null,title),...kids)
      const btn=(label,fn,hot=false,disabled=false)=>h('button',{type:'button',disabled:!!disabled,onClick:fn,className:hot?'dr-hot':''},label)
      function action(label,op,extra={},text='',hot=false,disabled=false){
        const a={action:op,...extra}
        return btn(label,()=>{
          if(!text)return call(a)
          requests.current.epoch++
          confirm({label,text,a})
        },hot,disabled||busy||ask||(!!text&&(info.panelBuild!==panelBuild||info.restartRequired)))
      }
      const field=(label,name,placeholder='')=>h('label',null,label,h('input',{value:form[name]||'',placeholder,autoComplete:'off',spellCheck:false,
        onChange:e=>change({...form,[name]:e.target.value})}))
      const yes=t('确认','Confirm'),cancel=t('取消','Cancel')
      const installed=!!info.active
      const pages=[t('初始化','Setup'),t('工作区','Workspace'),t('接入','Connect'),t('运行环境','Runtime')]
      const indices=settings?[0,3]:[1,2]
      const companions=info.companions||[]
      const blocked=!componentsReady(companions)
      const labels={
        bundled:t('内置（宿主已加载）','Bundled (loaded in host)'),
        reused:t('复用兼容组件（宿主已加载）','Reusing compatible plugin (loaded in host)'),
        offline:t('无当前宿主回执（未连通）','No current-host receipt (not connected)'),
        inactive:t('已安装但未加载','Installed but not loaded'),
        duplicate:t('检测到多个实例','Multiple instances detected'),
        incompatible:t('版本或构建不匹配','Version or build mismatch'),
        advisor:t('已有独立 Advisor','Separate Advisor present'),
        disabled:t('已停用','Disabled'),
        collision:t('组件 ID 被占用','Component ID already taken')
      }
      const health=info.health||{runtime:{state:'checking',missing:[]},
        service:{state:'unavailable'},projects:{state:'unknown',count:0,active:0},hook:{state:'unknown'}}
      const svc=health.service,runtime=health.runtime,projectHealth=health.projects,hookHealth=health.hook
      const service=svc.stage||'—'
      const stamp=svc.time?new Date(svc.time*1000).toLocaleString():'—'
      const serviceName={
        recovering:t('自动恢复中','Recovering'),
        unavailable:t('不可用','Unavailable'),stopped:t('未运行','Not running'),
        running:t('运行中','Running'),starting:t('启动中','Starting'),
        degraded:t('部分任务异常','Degraded'),failed:t('失败','Failed'),stale:t('心跳过期','Stale heartbeat')
      }[svc.state]
      const serviceMeta=[
        svc.stage&&('stage '+svc.stage),svc.pid&&('PID '+svc.pid),
        svc.time&&(t('心跳 ','Heartbeat ')+stamp)
      ].filter(Boolean).join(' · ')
      const serviceSummary=[
        serviceMeta||(svc.state==='unavailable'
          ?t('运行时尚未安装，服务不可用。','Runtime not installed; service unavailable.')
          :t('未检测到服务心跳。','No service heartbeat detected.')),
        svc.stale?t('心跳已过期（超过 30 秒未更新）。','Heartbeat is stale (not updated for over 30 seconds).'):'',
        svc.error?t('错误代码：','Error code: ')+svc.error:'',
        svc.errors?.length&&svc.errors.join(', '),
        svc.detail?t('详情：','Detail: ')+svc.detail:''
      ].filter(Boolean).join('\n')
      const serviceNext={
        recovering:t('正在重试健康检查或重新连接。稍后刷新，无需重复启动。','Retrying health check or reconnecting. Refresh shortly without starting again.'),
        degraded:t('后台服务仍在运行。请检查活动任务与账本，刷新后再提交候选。','Worker active. Check affected tasks and ledgers before submitting.'),
        unavailable:t('请先完成一键初始化。','Initialize the runtime first.'),
        stopped:t('在“运行环境”手动启动服务；请求发出后等待 worker 阶段并刷新，请求不等于已运行。','Start services manually under Runtime. After requesting, wait for the worker stage and refresh; a request does not mean running.'),
        running:t('服务已运行。升级、回滚或停用前请先在“运行环境”手动停止；关闭 DSH 不会停止后台服务。','Services are running. Stop them manually under Runtime before upgrading, rolling back or deactivating. Closing DSH does not stop them.'),
        starting:t('启动中，请等待 worker 阶段并刷新；若失败或超过 30 秒无心跳，请导出诊断并检查端口/日志，勿删除数据库或 PID 文件。','Startup in progress. Wait for the worker stage and refresh. If it fails or has no heartbeat for 30 seconds, export diagnostics and check ports/logs; do not delete the database or PID files.'),
        failed:t('按失败代码/详情处理并导出诊断，再在“运行环境”手动停止后启动；不要删除数据库、PID 文件或接管未知进程。','Resolve the failure code/detail and export diagnostics, then stop and start services manually under Runtime. Do not delete the database or PID files or take over unknown processes.'),
        stale:t('心跳过期，不能确认服务仍在运行。请导出诊断、检查进程/端口和日志，再手动停止并启动；勿删除数据库或 PID 文件。','The heartbeat is stale, so the service cannot be confirmed running. Export diagnostics, check processes/ports and logs, then stop and start manually; do not delete the database or PID files.')
      }[svc.state]
      const serviceHint=svc.error?tips[svc.error]:''
      const runtimeName={
        checking:t('检查中','Checking'),missing:t('未安装','Not installed'),
        incomplete:t('文件不完整','Incomplete'),installed:t('已安装','Installed')
      }[runtime.state]
      const runtimeSummary=runtime.state==='installed'?t('当前运行时 ','Active runtime ')+runtime.version:
        runtime.state==='incomplete'?t('缺少文件：'+runtime.missing.join('、'),'Missing files: '+runtime.missing.join(', ')):
        runtime.state==='missing'?t('未检测到已启用的运行时。','No active runtime detected.'):
        t('正在读取本机安装状态。','Reading local installation state.')
      const runtimeNext=runtime.state==='incomplete'
        ?t('文件缺失不等于可用；请在“运行环境”手动校验安装或重新升级/校验，不会自动覆盖、修复或启动服务。','Missing files mean the runtime is not ready. Verify or reinstall manually under Runtime; nothing is overwritten, repaired or started automatically.')
        :t('初始化会校验文件并启动服务，Hook 需在项目管理单独配置。','Setup verifies files and starts services. Connect hooks separately in Projects.')
      const projectName=projectHealth.state==='unavailable'?t('不可用','Unavailable'):
        projectHealth.state==='unknown'?t('无法读取','Unreadable'):
        projectHealth.count?t('已绑定 '+projectHealth.count+' 个',projectHealth.count+' bound'):t('未绑定','Not bound')
      const projectSummary=projectHealth.state==='unavailable'?t('运行时尚未安装，项目账本状态不可用。','Runtime not installed; project ledger state is unavailable.'):
        projectHealth.state==='unknown'?t('未读取到项目记录，无法确认绑定状态。','No project records were read; bindings cannot be confirmed.'):
        projectHealth.count?t('活动任务：'+projectHealth.active+' 个。已绑定不代表账本完整性已经校验。','Active attempts: '+projectHealth.active+'. A binding does not mean ledger integrity has been verified.'):
        t('尚未绑定项目账本。','No project ledger is bound.')
      const projectNext=projectHealth.state==='unavailable'
        ?t('请先初始化，再前往项目管理。','Initialize first, then open DART Projects.')
        :projectHealth.state==='unknown'
        ?t('刷新状态并在“项目”核对绑定；不要自动重绑。','Refresh and verify bindings under Projects; do not rebind automatically.')
        :projectHealth.count
        ?t('在“项目”核对账本状态并处理活动任务；需要空闲状态的操作前先完成手动同步、候选提交或过期结算。','Check ledger state and settle active attempts under Projects; sync, submit a candidate or settle expiry manually before actions that require an idle project.')
        :t('在“项目”手动绑定本地根目录或项目根内的账本；不会自动扫描、绑定或解除已有项目。','Bind a local root or a ledger inside it manually under Projects; projects are never scanned, bound or detached automatically.')
      const hookName={unavailable:t('不可用','Unavailable'),configured:t('已配置（待核对）','Configured (verify)'),
        not_configured:t('未配置','Not configured'),unknown:t('未知','Unknown')}[hookHealth.state]
      const hookSummary=hookHealth.state==='configured'
        ?t('检测到受管 Hook 配置记录；不代表 hooks.json 仍匹配、Codex 已信任或事件已连通。','Managed hook configuration is recorded; hooks.json may differ and Codex trust or event delivery is not confirmed.')
        :hookHealth.state==='not_configured'?t('未检测到受管 Hook 配置记录。','No managed hook configuration is recorded.')
        :hookHealth.state==='unavailable'?t('运行时尚未安装，无法读取 Hook 配置。','Runtime not installed; hook configuration is unavailable.')
        :t('未能确认 Hook 配置状态。','Hook configuration state could not be confirmed.')
      const ready=readyForProjects(info)
      const restartNeeded=!!info.panelBuild&&info.panelBuild!==panelBuild||info.restartRequired
      const upgrade=installed&&info.targetRuntime&&info.active!==info.targetRuntime
      const setupHint=info.checkFailed?t('无法获取最新运行状态，请刷新。','Unable to check current status. Refresh to retry.'):
        busy==='install'||info.installing?t('正在初始化并检查后台服务，请稍候。','Initializing and checking services. Please wait.'):
        blocked?tips.COMPONENT_CONFLICT:
        upgrade?t('运行时需要升级。请在“初始化”点击“一键初始化 / 升级”。','This runtime needs an upgrade. Under Setup, choose Initialize / upgrade.'):
        runtime.state!=='installed'?runtimeNext:
        svc.state==='running'&&!ready?t('未能确认最新的 Worker 心跳，请刷新运行环境。','A recent worker heartbeat could not be confirmed. Refresh Runtime.'):
        serviceNext
      const hookNext=ready?t('前往 DART 项目管理 → 项目配置 → 接入，完成配置后在 Codex 信任新增 Hook。','Open DART Projects → Workspace → Connect, then trust new hooks in Codex.'):
        t('运行环境就绪后再配置 Hook。','Configure hooks once the runtime is ready.')
      const companionSummary=c=>['bundled','reused'].includes(c.state)
        ?(c.kind==='bridge'
          ?t('宿主已加载；本地回执匹配当前 DSH 进程与端口。实际 MCP 调用请在 Bridge 面板确认。','Loaded in host; local receipt matches this DSH process and port. Confirm live MCP calls in the Bridge panel.')
          :t('宿主已加载；本检查不探测额度端点或实际配额连通。请在 Quota 面板单独核验。','Loaded in host; this check does not probe the quota endpoint or live connectivity. Verify separately in the Quota panel.'))
        :c.state==='offline'?t('未发现匹配当前 DSH 进程与端口的 Bridge 回执，不能视为已连通。','No Bridge receipt matches this DSH process and port; not confirmed connected.')
        :t('状态未通过，不能视为可复用或已连通。','State did not pass; not reusable or confirmed connected.')
      const companionNext=c=>({
        bundled:t('已使用内置组件；需停用或更换时请手动处理并核实状态，不会自动切换或接入。','The bundled companion is loaded. Disable or replace it manually and verify state; no automatic switching or connection.'),
        reused:t('已复用兼容组件，不会同时启动内置副本；实际连通请在对应面板核验，勿重复启用。','A compatible plugin is reused and no bundled copy starts. Verify live connectivity in its panel and do not enable duplicates.'),
        offline:t('检查端口和回执文件后，在本机手动启用 Bridge 或刷新；不会自动启动、修改端口或接入。','Check the port and receipt file, then enable Bridge locally or refresh manually; nothing is started, reconfigured or connected automatically.'),
        inactive:t('组件存在但未加载；检查宿主状态后手动重启或启用，DART 不会自动接入。','The plugin exists but is not loaded. Check the host, then restart or enable it manually; DART never connects it automatically.'),
        duplicate:t('只保留一个组件并手动重启宿主；不要同时启用多个实例，DART 不会自动禁用。','Keep one instance and restart the host manually. Do not enable duplicates; DART never disables them automatically.'),
        incompatible:t('核实已有组件的版本/构建并手动选择保留或停用；不会自动替换或启用副本。','Verify the existing plugin version/build and keep or disable it manually; no version is replaced or enabled automatically.'),
        advisor:t('先手动处理独立 Advisor 的重复注册，再刷新；不会自动停用或替换。','Resolve the separate Advisor registration manually and refresh; nothing is disabled or replaced automatically.'),
        disabled:t('如确实需要，请在插件设置中手动启用并核验；DART 不会自动切换开关。','If needed, enable and verify it manually in plugin settings; DART never changes switches automatically.'),
        collision:t('组件 ID 被其它包占用；核实来源并手动处理，不会覆盖其它组件。','Another package uses this component ID. Verify its origin and resolve manually; nothing is overwritten.')
      }[c.state]||t('请核对组件与宿主状态后手动处理；不会自动接入。','Check the companion and host state and resolve manually; nothing connects automatically.'))
      const choices=info.projects||[]
      const id=selected?.id
      React.useEffect(()=>{
        if(settings||!choices.length||selected||form.newProject||busy||problem)return
        const last=localStorage.getItem('dart.selected')
        const match=choices.find(b=>b.id===last)||choices[choices.length-1]
        call({action:'inspect',id:match.id})
      },[choices.length,busy,problem])
      const current=choices.find(b=>b.id===id)
      const textOf=value=>typeof value==='string'||typeof value==='number'?String(value):''
      const decisionName=value=>({approve:t('已批准','Approved'),approved:t('已批准','Approved'),
        reject:t('已驳回','Rejected'),rejected:t('已驳回','Rejected')})[value]||''
      const review=selected?.review&&typeof selected.review==='object'&&!Array.isArray(selected.review)?selected.review:null
      const reviewTask=textOf(review?.task),reviewCandidate=textOf(review?.candidateId)
      const reviewed=decisionName(textOf(review?.decision||review?.status))
      const artifacts=Array.isArray(review?.artifacts)?review.artifacts.filter(a=>a&&typeof a==='object'):[]
      const reviewConfirm=decision=>[
        decision==='approve'?t('审核结论：批准','Decision: approve'):t('审核结论：驳回','Decision: reject'),
        t('任务：','Task: ')+reviewTask,t('候选 ID：','Candidate ID: ')+reviewCandidate,
        ...artifacts.map(a=>t('产物：','Artifact: ')+textOf(a.path)+'\nSHA-256  '+textOf(a.sha256)),
        t('审核意见：','Review comment: ')+reviewText.trim()
      ].join('\n')
      const reviewSection=selected&&section(t('人工验收','Manual acceptance'),
        p(t('仅本机 DSH 所有者可提交人工验收。核对候选 ID、产物路径和 SHA-256，填写审核意见；批准或驳回均需二次确认。','Only the local DSH owner can submit manual acceptance. Verify the candidate ID, artifact paths and SHA-256 values, enter a review comment; both approval and rejection require a second confirmation.')),
        !review?p(t('当前没有待验收候选。提交候选后在此核对。','No candidate is awaiting review. Submit a candidate, then verify it here.')):
        h('div',null,
          p(t('任务：','Task: ')+(reviewTask||'—')),
          p(t('候选 ID：','Candidate ID: ')+(reviewCandidate||'—')),
          p(t('产物路径与 SHA-256：','Artifact paths and SHA-256:')),
          artifacts.length?artifacts.map((a,i)=>h('div',{className:'dr-band',key:textOf(a.path)+'#'+i},
            p(t('路径：','Path: ')+(textOf(a.path)||'—')),p('SHA-256  '+(textOf(a.sha256)||'—')))):
            p(t('未报告产物摘要。','No artifact digests reported.')),
          reviewed&&h('div',{className:'dr-band',role:'status'},
            p(t('审核结论：','Review outcome: ')+reviewed),
            textOf(review.reason)&&p(t('审核意见：','Review comment: ')+textOf(review.reason))),
          !reviewed&&h('div',null,
            h('label',null,t('审核意见（必填）','Review comment (required)'),
              h('textarea',{value:reviewText,rows:4,required:true,placeholder:t('请填写核对依据或驳回原因','Describe what you verified or why you reject'),
                onChange:e=>writeReview(e.target.value)})),
            row(action(t('批准','Approve'),'review',{id,task:reviewTask,candidateId:reviewCandidate,
              decision:'approve',reason:reviewText.trim()},reviewConfirm('approve'),true,!reviewText.trim()||!reviewTask||!reviewCandidate),
              action(t('驳回','Reject'),'review',{id,task:reviewTask,candidateId:reviewCandidate,
                decision:'reject',reason:reviewText.trim()},reviewConfirm('reject'),false,!reviewText.trim()||!reviewTask||!reviewCandidate)))),
        !reviewed&&reviewDone?.id===selected.id&&h('div',{className:'dr-band',role:'status'},
          p((reviewDone.decision==='approve'?t('已批准：','Approved: '):t('已驳回：','Rejected: '))+reviewDone.candidateId),
          p(t('审核意见：','Review comment: ')+reviewDone.reason)))
      const panel=[
        ()=>h(React.Fragment,null,
          section(t('Windows x64 · 用户级安装','Windows x64 · Per-user setup'),
            p(info.target||'—'),
            p(!info.platform?t('检查中…','Checking…'):installed?t('当前运行时 ','Active runtime ')+info.active:t('运行时尚未安装','Runtime not installed')),
            p(t('安装并校验运行环境，启动 PostgreSQL 和 Temporal。系统重启后，下次打开 DSH 会恢复服务。手动停止可关闭自动恢复。','Install and verify the runtime, start PostgreSQL and Temporal. Reopen DSH after a reboot to resume. Stop services to disable recovery.')),
            ...companions.map(c=>h('div',{className:'dr-band'+(c.ok?'':' dr-bad'),key:c.kind},(c.kind==='bridge'?'Bridge':'Quota')+' · '+c.version+' · '+labels[c.state])),
            p(t('仅报告内置/复用与连通状态，保留独立安装和原有配置；不会自动启用 Bridge 或 Quota。','Reports bundled/reused and connectivity state only. Independent plugins and settings are preserved; Bridge and Quota are never enabled automatically.')),
            field(t('离线包完整路径，留空使用内置包','Full offline path, leave empty for bundled runtime'),'offline','C:\\Downloads\\dart-0.1.4-win32-x64.dartpack'),
            row(action(form.offline?t('离线安装','Install offline'):(installed?t('一键初始化 / 升级','Initialize / upgrade'):t('一键初始化','Initialize')),'install',{offline:form.offline||''},
              (form.offline||(info.embedded?t('内置签名包','Signed package'):'GitHub Releases'))+' → '+info.target+'\n'+Math.ceil((info.bytes||0)/1048576)+' MiB · '+t('验签通过后启动本地数据库与 Temporal，并在重新打开 DSH 时恢复服务。仅用于可信单用户电脑，Temporal 回环接口未鉴权。','Start the database and Temporal after verification and resume when DSH reopens. Trusted single-user PCs only. Temporal loopback is unauthenticated.'),true,blocked||info.platform!=='win32-x64'),
              busy==='install'?btn(cancel,()=>bridge({action:'cancel'}).catch(e=>error(e.message))):null)),
          section(t('版本与移除','Versions & removal'),p((info.active||'—')+'  /  '+(info.previous||'—')),
            p(t('卸载前请先停止服务、移除 DART Hook、结算活动任务并停用运行时。直接在宿主移除插件不会清理这些内容。','Stop services, remove DART hooks, settle active tasks and deactivate before removal. Removing the plugin in DSH alone does not clean up these resources.')),
            row(action(t('回切上一版','Roll back'),'rollback',{},t('仅切换已验签程序，保留当前数据。','Restore the verified program only. Keep current data.'),false,!info.previous),
              action(t('停用运行时','Deactivate'),'uninstall',{},t('停止使用此版本，保留安装文件、账本与备份。随后可在 DSH 移除管理插件。','Keep files, ledgers and backups. Remove the manager separately in DSH.'),false,!installed)))),
        ()=>h(React.Fragment,null,
          row(btn(t('＋ 新建项目','＋ New project'),()=>{requests.current.epoch++;select(null);change({newProject:true});show(null);say('');error('')},false,busy||ask),
            selected&&btn(t('Codex 接入','Codex setup'),()=>tab(2),true,busy||ask||selected.readOnly)),
          !selected&&section(t('01   选择工作区','01   Choose a workspace'),
            p(t('选择或新建文件夹。账本单独保存在 DART 用户目录，项目源码不变。','Choose or create a folder. Your ledger stays in DART user data, outside source control.')),
            btn(t('选择工作区','Choose workspace'),choose,true,busy||ask),
            field(t('项目根目录','Project root'),'root','C:\\Projects\\MyWork'),
            p(t('普通对话只记录会话。首次工具执行回执启动两小时任务，交付 progress.md 后人工验收。','Prompts register sessions. The first tool result starts a two-hour task. Submit progress.md for human review.')),
            action(t('创建账本并继续','Create ledger and continue'),'bind',{root:form.root,auto:true},
              (form.root||'')+'\n'+t('允许此目录收到首个工具回执后自动启动记录。不会发起模型请求或自动验收。','Allow automatic recording after the first tool result here. No model calls or automatic approval.'),true,!form.root)),
          selected&&section(t('当前项目','Current project'),p(selected.root),
            p((selected.paused?t('暂停记录','Paused'):selected.auto?t('自动记录','Automatic'):t('手动管理','Manual'))+' · '+(selected.active?t('执行中','Running'):t('空闲','Idle'))),
            selected.auto&&p(t('已登记会话 ','Sessions ')+Object.keys(current?.sessions||{}).length+' · '+t('等待执行 ','Queued ')+Object.values(current?.sessions||{}).filter(s=>s.state==='queued').length),
            !selected.readOnly&&row(action(selected.paused?t('恢复记录','Resume recording'):t('暂停记录','Pause recording'),'pause',{id},selected.root,false,!!selected.active))),
          selected&&section(selected.projectId+' · #'+selected.cursor.seq,p(selected.database),p('Checkpoint · '+selected.checkpoint),
            ...selected.tasks.map(x=>h('div',{key:x.id},btn(x.id+'  /  '+x.status,()=>change({...form,task:x.id}),form.task===x.id),p(x.title))),
            field(t('任务 ID，可留空导出全项目','Task ID, optional for full export'),'task'),
            row(action(t('导出恢复文件','Export RESUME'),'resume',{id,task:form.task},t('在用户目录生成只读恢复上下文，文件可能包含项目资料。','Write a private recovery context. It can contain project information.'),true),
              action(t('备份','Back up'),'backup',{id},t('创建独立 SQLite 快照。','Create a SQLite snapshot.')),
              action(t('解除绑定','Detach'),'detach',{id},t('仅解除管理关系，保留账本和历史。','Remove the binding only. Preserve the ledger and history.'),false,!!selected.active)),
            selected.readOnly?p(t('外部账本只读','Read-only external ledger')):
            selected.active?h('div',null,p(selected.active.task+' · '+new Date(selected.active.deadline*1000).toLocaleString()+' · '+selected.observations),
              row(action(t('同步','Sync'),'sync',{id},t('登记新 Hook 观察记录。','Ingest new observations.')),
                action(t('提交候选','Submit candidate'),'candidate',{id,run:selected.active.run},t('对计划输出计算摘要并提交，不登记验收。','Hash declared outputs and submit for review. No acceptance.')),
                action(t('结算过期','Settle expiry'),'expire',{id,run:selected.active.run},t('只结算已到期任务，不延长或重试。','Settle only when due. No extension or retry.')))):
              selected.auto?p(t('在此目录的 Codex 新对话中发送任务。新会话排队等待当前候选验收。','Send your task in a new Codex conversation in this directory. Other sessions wait for review.')):h('div',null,field(t('目标 Codex 线程 ID','Target Codex thread ID'),'session'),
              action(t('开始两小时任务','Start two-hour task'),'begin',{id,task:form.task,session:form.session},
                t('在本地账本创建 Attempt，限定根目录和 Codex 线程，不调用模型。','Open an attempt for this root and thread. No model call.')+'\n'+selected.root+'\n'+(form.task||'')+' / '+(form.session||''),false,!form.task||!form.session))),
          reviewSection,
          selected?.reviewHistory?.length>0&&section(t('最近验收记录','Recent review decisions'),
            ...selected.reviewHistory.map(r=>h('div',{key:r.candidateId,className:'dr-band'},
              p(r.task+' · '+decisionName(r.decision)+' · '+r.candidateId),
              p(t('审核意见：','Comment: ')+r.reason),
              p(t('验证记录：','Verification: ')+(r.verificationId||t('待核对','Pending'))+' · '+(r.verdict||'—')),
              ...r.artifacts.map(a=>p(a.path+' · SHA-256 '+a.sha256))))),
          choices.length>0&&section(t('历史项目','Project history'),
            ...choices.map(b=>h('div',{key:b.id,className:'dr-project'},row(
              action(b.projectId+' · v'+b.version,'inspect',{id:b.id},'',b.id===id),
              h('small',null,b.active?t('执行中','Running'):b.paused?t('已暂停','Paused'):b.readOnly?t('只读','Read only'):t('已绑定','Bound'))),p(b.root)))),
          selected&&!selected.readOnly&&h('details',null,h('summary',null,t('删除项目','Delete project')),
            field(t('输入项目 ID 确认删除 ','Enter project ID to delete ')+selected.projectId,'deleteName'),
            action(t('删除账本','Delete ledger'),'delete',{id,name:form.deleteName},selected.root+'\n'+t('先备份，再删除受管账本和绑定。项目源码和其他项目不受影响。','Back up and delete this managed ledger and binding. Project files and other projects are preserved.'),false,!!selected.active||form.deleteName!==selected.projectId)),
          !selected&&h('details',null,h('summary',null,t('高级 · 自定义计划或只读导入','Advanced · Custom plan or read-only import')),
            field(t('已有账本路径，留空新建','Existing ledger path, leave empty to create'),'ledger'),
            form.ledger?h('div',null,field(t('项目 ID','Project ID'),'projectId'),field(t('计划版本','Plan version'),'version')):
              p(t('读取根目录 plan.v1.json。没有时建立示例任务 Review，输出为 progress.md。','Reads plan.v1.json in the root. Otherwise creates a sample Review task expecting progress.md.')),
            action(t('绑定项目','Bind project'),'bind',{root:form.root,ledger:form.ledger,projectId:form.projectId,version:form.version},
              (form.root||'')+'\n'+(form.ledger?t('只读导入 ','Import read-only ')+form.ledger:t('在 DART 用户目录新建账本。','Create a new ledger under DART.')),true,!form.root))),
        ()=>section(t('02   接入 Codex','02   Connect Codex'),
          p(selected?.root||t('请先选择项目。','Choose a project first.')),
          p(t('一套公共 Hook 按工作目录和会话分流。重复配置不会重复写入。Bridge 编排与 Quota 由各自面板管理。','Shared hooks route by project root and session. Reconnecting is idempotent. Bridge orchestration and Quota have separate controls.')),
          p(t('请在 Codex 设置 → Hooks 手动信任新增的 8 条命令。如不了解操作方法，可向 DSH 求助，使用电脑操作能力协助完成。','Trust the new hooks in Codex. You can ask DSH for computer-use assistance.')),
          p(t('若未登录，请先登录。若桌面项目列表未显示此路径，请手动添加上方目录，再新建对话。','Sign in if needed. If this folder is missing in Codex, add it manually and start a new chat there.')),
          h('label',null,h('input',{type:'checkbox',checked:!form.noLaunch,onChange:e=>change({...form,noLaunch:!e.target.checked})}),t('配置后打开 Codex','Open Codex after setup')),
          action(t('一键配置','Connect now'),'connect',{id,launch:!form.noLaunch},t('备份并合并八个 DART Hook。勾选打开时会查询本机账号状态并请求打开项目。不会修改信任设置。','Merge eight DART hooks with a backup. Opening checks local sign-in and requests the folder. Trust settings stay unchanged.')+'\n'+info.codex,true,!selected||selected.readOnly||selected.paused),
          p(hookName+' · '+hookSummary),
          h('details',null,h('summary',null,t('高级 · 全局 Hook 管理（影响所有项目）','Advanced · Global hooks (all projects)')),
          action(t('预览配置','Preview changes'),'preview',{},'',true),
          preview&&h('div',null,p(preview.path),p(preview.events.join(' · ')),
            p(t('现有组数 ','Existing groups ')+preview.existing+' · '+(preview.matches?t('已写入，信任需在 Codex 核查','Written. Check trust in Codex.'):t('尚未应用当前版本','Current configuration pending'))),
            row(action(t('备份并接入','Back up & connect'),'enable',{token:preview.token},t('备份现有文件，合并 8 个处理器。请在 Codex 审核授权。','Back up the file and merge eight handlers. Review trust in Codex.')+'\n'+preview.path,true),
              action(t('移除 DART Hook','Remove DART hooks'),'remove',{token:preview.token},t('仅移除未被修改的受管处理器。','Only remove unchanged managed entries.'),false,!preview.managed))))),
        ()=>h(React.Fragment,null,
          section(t('运行时文件','Runtime files'),p(info.active),
            ...Object.entries(info.binaries||{}).map(([name,found])=>p(name+' · '+(found?t('已部署','Present'):t('文件缺失','Missing')))),
            p(t('可在此重新校验安装。服务运行状态以上方心跳为准。','Recheck installation here. See heartbeat above for service status.'))),
          section(t('后台调度 · 实验性','Background scheduler · Experimental'),
          p('Temporal · '+serviceName+' · '+service+(svc.pid?' · PID '+svc.pid:'')+(svc.time?' · '+stamp:'')),
          p(serviceSummary),
          serviceHint&&p(t('处理建议：','Guidance: ')+serviceHint),
          p(t('仅限可信单用户计算机。PostgreSQL 使用本地密码，Temporal 回环接口未鉴权。启动后独立运行，收集事件并处理到期。关闭 DSH 不会停止服务。','For trusted single-user PCs only. PostgreSQL uses a local password. Temporal loopback has no authentication. Runs independently, collects events and processes deadlines after DSH exits.')),
          row(action(t('启动服务','Start services'),'start',{},t('启动本地数据库、Temporal 和 Worker，允许在重新打开 DSH 时恢复？手动停止可取消。','Start the local database, Temporal and worker and recover on DSH launch until manually stopped?'),true),
            action(t('停止服务','Stop services'),'stop',{},t('停止 DART 服务。队列保留。','Stop DART services and keep the queue.')))),
          section(t('诊断','Diagnostics'),p(t('自动建窗与额度续接未启用。请手动转交恢复文件。','Automatic desktop creation and quota resumption are off. Transfer the recovery file manually.')),
            p(t('健康检查失败时，先导出诊断并保留账本、备份与 PID 文件；不要删除数据库或自动接管未知进程。','When a health check fails, export diagnostics and keep ledgers, backups and PID files. Do not delete the database or take over unknown processes.')),
            row(action(t('校验安装','Verify installation'),'verify'),action(t('导出诊断','Export diagnostics'),'diagnostic',{},t('只导出版本、平台和运行状态。','Export versions, platform and status only.')))))
      ]
      const healthRow=(key,title,state,summary,next,tone='')=>h('div',{className:'dr-band'+(tone?' '+tone:''),key},
        row(h('strong',null,title),h('span',{className:'dr-pill'},state)),
        summary&&p(summary),next&&p(t('下一步：','Next: ')+next))
      const healthRows=[
        healthRow('runtime',t('运行时安装','Runtime install'),runtimeName,runtimeSummary,runtimeNext,runtime.state==='incomplete'?'dr-bad':''),
        healthRow('service',t('后台服务','Background service'),serviceName,serviceSummary,[serviceNext,serviceHint].filter(Boolean).join('\n'),svc.state==='failed'?'dr-bad':['stale','degraded'].includes(svc.state)?'dr-warn':''),
        healthRow('projects',t('项目账本','Project ledgers'),projectName,projectSummary,ready?projectNext:'',projectHealth.state==='unknown'?'dr-warn':''),
        healthRow('hooks',t('Codex Hook 配置','Codex hook configuration'),hookName,hookSummary,hookNext),
        ...companions.map(c=>healthRow(c.kind+'-health',(c.kind==='bridge'?'Bridge':'Quota')+' · '+c.version,labels[c.state]||c.state,companionSummary(c),companionNext(c),c.ok?'':'dr-bad'))
      ]
      const healthSection=section(t('健康状态与下一步','Health & next steps'),
        p(t('运行环境、项目绑定与 Hook 信任分开管理。','Runtime, project binding and hook trust are separate steps.')),
        ...healthRows)
      return h('div',{className:'dart-view'},h('style',null,css+'.dart-view{min-height:0;flex:1}.dart-view .dr-tabs{display:inline-flex;gap:4px;padding:4px;border-radius:14px;background:#85899018;margin-top:14px}.dart-view .dr-tabs button{border:none;font-weight:500}.dart-view .dr-tabs button.dr-hot{color:inherit;background:#92959c33;box-shadow:0 1px 3px #12151c1a}.dart-view main{padding-top:16px}.dart-view button:hover{background-color:#88929918}.dart-view button.dr-hot:hover{background-color:#066556}.dart-view main{max-width:900px}.dart-view input[type=checkbox]{width:auto;display:inline;margin-right:8px}.dart-view details,.dart-view .dr-project{padding:14px 0;border-bottom:1px solid #89929b30}.dart-view summary{cursor:pointer}.dart-view section{background:#8798a406;border-radius:16px}.dart-view button{border-radius:11px}.dart-view button.dr-hot{background:#08796c}.dart-view hr{border:0;border-top:1px solid #89929b38;margin:22px 0}'),h('main',null,
        row(h('h2',null,settings?'DART':t('项目配置','Project setup')),h('small',{style:{flex:1}},'v0.1.5 · '+t('实验版','Experimental')),
          btn(t('刷新','Refresh'),()=>refresh(),false,busy||ask),
          btn(t('English','中文'),()=>{const next=lang==='zh'?'en':'zh';language(next);localStorage.setItem('dart.ui',next)})),
        h('div',{className:'dr-tabs'},...indices.map(i=>h('button',{type:'button',key:i,disabled:(!installed&&i>0)||!!ask,className:page===i?'dr-hot':'',onClick:()=>{tab(i);say('');error('')}},pages[i]))),
        restartNeeded&&h('div',{role:'alert',className:'dr-band dr-bad'},restart),
        ask&&h('section',{ref:locate,tabIndex:-1,className:'dr-confirm',role:'alertdialog','aria-label':ask.label},h('h3',null,ask.label),p(ask.text),row(btn(cancel,()=>confirm(null)),btn(yes,()=>call({...ask.a,confirm:true}),true))),
        (busy||problem||note)&&h('div',{role:'status',ref:problem?locate:null,tabIndex:-1,className:'dr-band'+(problem?' dr-bad':'')},busy?t('处理中…','Working…'):problem?problem+' · '+(tips[problem]||t('请查看下方健康状态，刷新或导出诊断；不要删除账本、数据库或 PID 文件。','Review the health status below, refresh or export diagnostics; do not delete ledgers, databases or PID files.')):note),
        settings&&installed&&!restartNeeded&&(ready&&busy!=='install'
          ?section(t('下一步','Next step'),p(t('打开 DART 项目管理 → 项目配置，选择文件夹并接入 Codex。','Open DART Projects → Project setup to choose a folder and connect Codex.')),
            btn(t('前往 DART 项目管理','Open DART Projects'),()=>refresh('open'),true,busy||ask))
          :section(t('运行环境尚未就绪','Runtime not ready'),
            p('Temporal · '+serviceName),p(setupHint),
            upgrade&&p(t('目标版本 ','Target build ')+info.targetRuntime),
            upgrade&&['running','starting','degraded','recovering'].includes(svc.state)&&p(t('升级前请先在“运行环境”停止服务。','Stop services under Runtime before upgrading.')),
            upgrade&&svc.state==='stale'&&p(t('旧心跳已过期。升级会先核对进程，遇到冲突请查看运行环境。','The old heartbeat expired. Setup checks the process first. Check Runtime if there is a conflict.')),
            !busy&&page===0&&!upgrade&&!blocked&&btn(t('查看运行环境','View runtime'),()=>tab(3),false,ask))),
        settings&&page===3&&healthSection,
        !installed&&!settings?p(t('请先进入 插件 → DART 任务与恢复 → 设置 → 一键初始化。','Open Plugins → DART → Settings → Initialize first.')):panel[installed?page:0]()))
    }
    return {inject:['slots','locale','layout','uiWorkspace'],apply(ctx){
      host=ctx
      ctx.slots.inject('plugins.bundle.settings',()=>ctx.slots.register({
        name:'plugins.bundle.settings',id:'dart-initialize',order:10
      },({subject})=>subject?.kind==='bundle'&&subject.pkg.name==='dsh-dart-manager'&&subject.pkg.enabled?h(Panel,{settings:true}):null))
      // DART_COMPANION_CLIENTS
      ctx.slots.inject('main',()=>ctx.slots.register({name:'main',key:'dart-projects'},Panel))
      ctx.slots.inject('conversation.view',()=>ctx.slots.register({
        name:'conversation.view',id:'dart-manager',order:25,label:()=>'DART'
      },Panel))
    }}
  }
})
