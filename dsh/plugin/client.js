window.__ModuleLoader__.load({
  id:'dsh-dart-manager',
  factory(require){
    const React=require('react'), h=React.createElement, use=React.useState
    const bridge=async payload=>{
      const resp=await fetch('api/dart-manager',{method:'POST',cache:'no-store',
        headers:{'content-type':'application/json','x-dart-panel':'1'},body:JSON.stringify(payload)})
      const data=await resp.json()
      if(!resp.ok||data.error)throw Error(data.error||'REQUEST_FAILED')
      return data.result
    }
    function Panel(){
      const [lang,language]=use(()=>localStorage.getItem('dart.ui')||(/zh/i.test(navigator.language)?'zh':'en'))
      const t=(zh,en)=>lang==='zh'?zh:en
      const [page,tab]=use(0), [info,set]=use({}),[form,change]=use({}),[selected,select]=use(null)
      const [preview,show]=use(null),[busy,wait]=use(''),[note,say]=use(''),[problem,error]=use('')
      const [ask,confirm]=use(null)
      const update=async()=>set(await bridge({action:'overview'}))
      React.useEffect(()=>{update().catch(e=>error(e.message))},[])
      React.useEffect(()=>{
        if(!info.active||busy)return
        const id=setInterval(()=>update().catch(()=>{}),12000)
        return ()=>clearInterval(id)
      },[info.active,busy])
      const tips={
        BUSY:t('请先停止服务，移除接入并完成活动任务。','Stop the service, disconnect hooks and settle open tasks.'),
        FILE:t('请使用本地 .dartpack 文件的完整路径。','Enter a full local path to the .dartpack file.'),
        CONFIG_CHANGED:t('配置已变化，请重新预览。','Configuration changed. Preview again.'),
        USER_MODIFIED:t('原有配置已修改，停止写入。请核对备份。','User edits detected. Review your backups before changing hooks.'),
        SIGNATURE:t('签名无效，请重新获取官方包。','Signature invalid. Obtain a new release.'),
        OWNER_REQUIRED:t('需在本机 DSH 所有者窗口操作。','Use the local DSH owner window.'),
        INSTALL_LOCK:t('另一个操作尚未结束。异常退出后请参考故障排查。','Another operation holds the lock. After a crash see troubleshooting.'),
        SELECT_READY_7200:t('请选择 7200 秒且状态为 ready 的任务。','Choose a ready task with a 7200-second timeout.'),
        FileNotFoundError:t('请检查路径和任务要求的输出文件。','Check the paths and required task outputs.'),
        PLAN_ID_REQUIRED:t('请核对现有账本的项目 ID 和计划版本。','Check project ID and plan version against the ledger.')
      }
      async function call(payload){
        const action=payload.action
        wait(action);say('');error('');confirm(null)
        try{
          const result=await bridge(payload)
          if(['preview','enable','remove'].includes(action))show(result)
          if(['inspect','begin','expire','candidate'].includes(action)){select(result);tab(1)}
          if(action==='bind'){select(await bridge({action:'inspect',id:result.id}));change({});tab(1)}
          if(action==='detach'){select(null);change({})}
          if(action==='install')tab(1)
          if(action==='uninstall'||action==='rollback'){select(null);show(null);tab(0)}
          say(result.path&&result.sha256?result.path+'\nSHA-256  '+result.sha256:
            action==='backup'||action==='diagnostic'?result.path:
            action==='sync'?t('新增记录 ','New observations ')+result.added:
            action==='start'||action==='stop'?t('已请求，请刷新查看服务状态。','Request sent. Refresh to check the service.'):
            action==='verify'?('Python '+result.python+' · Temporal SDK '+result.sdk):
            action==='enable'?t('已写入。请在 Codex 中审核信任。','Written. Review trust in Codex.'):
            t('操作已完成','Done'))
          await update()
        }catch(e){error(e.message)}finally{wait('')}
      }
      const css='.dart-view{font:14px/1.58 system-ui,sans-serif;height:100%;overflow:auto;color:inherit;container-type:inline-size}.dart-view *{box-sizing:border-box}.dart-view main{max-width:820px;padding:22px;margin:auto}.dart-view h2,.dart-view h3{font:inherit;font-weight:650;margin:0 0 6px}.dart-view h2{font-size:23px;letter-spacing:1px}.dart-view h3{font-size:16px}.dart-view p{margin:5px 0 12px;opacity:.83;overflow-wrap:anywhere;white-space:pre-wrap}.dart-view .dr-flex{display:flex;flex-wrap:wrap;align-items:center;gap:8px}.dart-view button,.dart-view input,.dart-view select{border:1px solid #82949c66;border-radius:8px;color:inherit;background:transparent;font:inherit;padding:7px 12px;max-width:100%}.dart-view button{cursor:pointer;overflow-wrap:anywhere}.dart-view button:hover{border-color:#14a595}.dart-view button:disabled{opacity:.42;cursor:default}.dart-view .dr-hot{background:#086e66;color:white;border-color:#086e66}.dart-view label{display:block;margin:12px 0}.dart-view input,.dart-view select{display:block;width:100%;margin-top:5px}.dart-view section{border:1px solid #8798a444;border-radius:14px;padding:18px;margin-top:16px}.dart-view .dr-band{background:#15998111;border-inline-start:3px solid #159981;padding:12px;margin:14px 0;overflow-wrap:anywhere;white-space:pre-wrap}.dart-view .dr-confirm{position:sticky;top:0;z-index:5;background:Canvas;color:CanvasText;border:2px solid #159981;box-shadow:0 8px 32px #0002}.dart-view :focus-visible{outline:2px solid #15ada2;outline-offset:2px}.dart-view small{letter-spacing:.04em}.dart-view .dr-bad{border-color:#e19039;background:#e1903915}@container(max-width:420px){.dart-view main{padding:12px}.dart-view section{padding:12px}}'
      const p=x=>h('p',null,x),row=(...items)=>h('div',{className:'dr-flex'},...items)
      const section=(title,...kids)=>h('section',null,h('h3',null,title),...kids)
      const btn=(label,fn,hot=false,disabled=false)=>h('button',{type:'button',disabled:!!disabled,onClick:fn,className:hot?'dr-hot':''},label)
      function action(label,op,extra={},text='',hot=false,disabled=false){
        const a={action:op,...extra}
        return btn(label,()=>text?confirm({label,text,a}):call(a),hot,disabled||busy||ask)
      }
      const field=(label,name,placeholder='')=>h('label',null,label,h('input',{value:form[name]||'',placeholder,autoComplete:'off',spellCheck:false,
        onChange:e=>change({...form,[name]:e.target.value})}))
      const yes=t('确认','Confirm'),cancel=t('取消','Cancel')
      const installed=!!info.active
      const pages=[t('安装','Install'),t('项目','Projects'),t('接入','Connect'),t('运行','Runtime')]
      const service=info.service?.stage||info.last?.stage||'—'
      const choices=info.projects||[]
      const id=selected?.id
      const panel=[
        ()=>h(React.Fragment,null,
          section(t('Windows x64 · 用户级安装','Windows x64 · Per-user setup'),
            p((info.platform||'—')+'   /   '+(info.target||'—')),p(t('下载或选择离线包，验签后部署私有 Python、Node、PostgreSQL、Temporal 及两个插件归档。不会自动修改 Codex、登录启动项或安装依赖插件。','Download or choose an offline file. Verify and stage private Python, Node, PostgreSQL, Temporal and two plugin archives. No automatic changes to Codex, startup settings or DSH registrations.')),
            field(t('离线包完整路径，留空从 GitHub 下载','Full offline path, leave empty for GitHub'),'offline','C:\\Downloads\\dart-0.1.1-win32-x64.dartpack'),
            row(action(form.offline?t('离线安装','Install offline'):t('下载并安装','Download & install'),'install',{offline:form.offline||''},
              (form.offline||'GitHub Releases')+' → '+info.target+'\n'+Math.ceil((info.bytes||0)/1048576)+' MiB · '+t('仅在验签及运行时自检成功后切换。','Switch only after signature and runtime checks.'),true,info.platform!=='win32-x64'),
              busy==='install'?btn(cancel,()=>bridge({action:'cancel'}).catch(e=>error(e.message))):null)),
          installed&&section(t('依赖插件','Companion plugins'),p(info.plugins),
            p(t('在 DSH 插件管理中逐一添加此目录的两个 tgz 文件。已装 Bridge、Quota 或独立 Advisor 时先比对来源，避免重复。','In DSH Plugins, add the two tgz files from this folder separately. Check any existing Bridge, Quota or standalone Advisor first.'))),
          section(t('版本与移除','Versions & removal'),p((info.active||'—')+'  /  '+(info.previous||'—')),
            row(action(t('回切上一版','Roll back'),'rollback',{},t('仅切换已验签程序，保留当前数据。','Restore the verified program only. Keep current data.'),false,!info.previous),
              action(t('停用运行时','Deactivate'),'uninstall',{},t('停止使用此版本，保留安装文件、账本与备份。随后可在 DSH 移除管理插件。','Keep files, ledgers and backups. Remove the manager separately in DSH.'),false,!installed)))),
        ()=>h(React.Fragment,null,
          section(t('项目账本','Project ledgers'),
            ...choices.map(b=>h('div',{key:b.id,style:{marginTop:8}},action(b.projectId+' · v'+b.version,'inspect',{id:b.id},'',b.id===id),p(b.root))),
            !choices.length&&p(t('尚未绑定项目。','No projects bound.'))),
          selected&&section(selected.projectId+' · #'+selected.cursor.seq,p(selected.database),p('Checkpoint · '+selected.checkpoint),
            ...selected.tasks.map(x=>h('div',{key:x.id},btn(x.id+'  /  '+x.status,()=>change({...form,task:x.id}),form.task===x.id),p(x.title))),
            field(t('任务 ID，可留空导出全项目','Task ID, optional for full export'),'task'),
            row(action(t('导出恢复文件','Export RESUME'),'resume',{id,task:form.task},t('在用户目录生成只读恢复上下文，文件可能包含项目资料。','Write a private recovery context. It can contain project information.'),true),
              action(t('备份','Back up'),'backup',{id},t('创建独立 SQLite 快照。','Create a SQLite snapshot.')),
              action(t('解除绑定','Detach'),'detach',{id},t('仅解除管理关系，保留账本和历史。','Remove the binding only. Preserve the ledger and history.'))),
            selected.readOnly?p(t('外部账本只读','Read-only external ledger')):
            selected.active?h('div',null,p(selected.active.task+' · '+new Date(selected.active.deadline*1000).toLocaleString()+' · '+selected.observations),
              row(action(t('同步','Sync'),'sync',{id},t('登记新 Hook 观察记录。','Ingest new observations.')),
                action(t('提交候选','Submit candidate'),'candidate',{id,run:selected.active.run},t('对计划输出计算摘要并提交，不登记验收。','Hash declared outputs and submit for review. No acceptance.')),
                action(t('结算过期','Settle expiry'),'expire',{id,run:selected.active.run},t('只结算已到期任务，不延长或重试。','Settle only when due. No extension or retry.')))):
              h('div',null,field(t('目标 Codex 线程 ID','Target Codex thread ID'),'session'),
              action(t('开始两小时任务','Start two-hour task'),'begin',{id,task:form.task,session:form.session},
                t('在本地账本创建 Attempt，限定根目录和 Codex 线程，不调用模型。','Open an attempt for this root and thread. No model call.')+'\n'+selected.root+'\n'+(form.task||'')+' / '+(form.session||''),false,!form.task||!form.session))),
          section(t('新增绑定','New binding'),field(t('项目根目录','Project root'),'root','C:\\Projects\\MyWork'),
            field(t('已有账本路径，留空新建','Existing ledger path, leave empty to create'),'ledger'),
            form.ledger?h('div',null,field(t('项目 ID','Project ID'),'projectId'),field(t('计划版本','Plan version'),'version')):
              p(t('读取根目录 plan.v1.json。没有时建立示例任务 Review，输出为 progress.md。','Reads plan.v1.json in the root. Otherwise creates a sample Review task expecting progress.md.')),
            action(t('绑定项目','Bind project'),'bind',{root:form.root,ledger:form.ledger,projectId:form.projectId,version:form.version},
              (form.root||'')+'\n'+(form.ledger?t('只读导入 ','Import read-only ')+form.ledger:t('在 DART 用户目录新建账本。','Create a new ledger under DART.')),true,!form.root))),
        ()=>section(t('Codex 处理器','Codex handlers'),p(info.codex),
          p(t('只为已启动的任务采集指定线程和精确工作目录的事件元数据。原始消息与命令正文不进入队列。Bridge 的 MCP 与 Quota 请在各自面板独立启用。','Only active tasks with a matching thread and exact working directory collect event metadata. Raw messages and command bodies are excluded. Configure Bridge MCP and Quota separately.')),
          action(t('预览配置','Preview changes'),'preview',{},'',true),
          preview&&h('div',null,p(preview.path),p(preview.events.join(' · ')),
            p(t('现有组数 ','Existing groups ')+preview.existing+' · '+(preview.matches?t('已写入，信任需在 Codex 核查','Written. Check trust in Codex.'):t('尚未应用当前版本','Current configuration pending'))),
            row(action(t('备份并接入','Back up & connect'),'enable',{token:preview.token},t('备份现有文件，合并 8 个处理器。请在 Codex 审核授权。','Back up the file and merge eight handlers. Review trust in Codex.')+'\n'+preview.path,true),
              action(t('移除 DART Hook','Remove DART hooks'),'remove',{token:preview.token},t('仅移除未被修改的受管处理器。','Only remove unchanged managed entries.'),false,!preview.managed)))),
        ()=>h(React.Fragment,null,section(t('后台调度 · 实验性','Background scheduler · Experimental'),
          p('Temporal · '+service+(info.last?.error?' · '+info.last.error:'')),
          p(t('仅限可信单用户计算机。PostgreSQL 使用本地密码，Temporal 回环接口未鉴权。启动后独立运行，收集事件并处理到期。关闭 DSH 不会停止服务。','For trusted single-user PCs only. PostgreSQL uses a local password. Temporal loopback has no authentication. Runs independently, collects events and processes deadlines after DSH exits.')),
          row(action(t('启动服务','Start services'),'start',{},t('允许在本机启动数据库、Temporal 和截止时间 Worker？','Start the local database, Temporal and deadline worker?'),true),
            action(t('停止服务','Stop services'),'stop',{},t('停止 DART 服务。队列保留。','Stop DART services and keep the queue.')))),
          section(t('诊断','Diagnostics'),p(t('自动建窗与额度续接未启用。请手动转交恢复文件。','Automatic desktop creation and quota resumption are off. Transfer the recovery file manually.')),
            row(action(t('校验安装','Verify installation'),'verify'),action(t('导出诊断','Export diagnostics'),'diagnostic',{},t('只导出版本、平台和运行状态。','Export versions, platform and status only.')))))
      ]
      return h('div',{className:'dart-view'},h('style',null,css),h('main',null,
        row(h('h2',null,'DART'),h('small',{style:{flex:1}},'v0.1.1 · '+t('实验版','Experimental')),
          btn(t('刷新','Refresh'),()=>update().catch(e=>error(e.message)),false,!!busy),
          btn(t('English','中文'),()=>{const next=lang==='zh'?'en':'zh';language(next);localStorage.setItem('dart.ui',next)})),
        row(...pages.map((label,i)=>h('button',{type:'button',key:i,disabled:(!installed&&i>0)||!!ask,className:page===i?'dr-hot':'',onClick:()=>{tab(i);say('');error('')}},label))),
        ask&&h('section',{className:'dr-confirm',role:'alertdialog','aria-label':ask.label},h('h3',null,ask.label),p(ask.text),row(btn(cancel,()=>confirm(null)),btn(yes,()=>call({...ask.a,confirm:true}),true))),
        (busy||problem||note)&&h('div',{role:'status',className:'dr-band'+(problem?' dr-bad':'')},busy?t('处理中…','Working…'):problem?problem+' · '+(tips[problem]||t('请核对环境与输入，详情见项目说明。','Check environment and input. See project guide.')):note),
        panel[installed?page:0]()))
    }
    return {inject:['slots'],apply(ctx){
      ctx.slots.inject('conversation.view',()=>ctx.slots.register({
        name:'conversation.view',id:'dart-manager',order:25,label:()=>'DART'
      },Panel))
    }}
  }
})
