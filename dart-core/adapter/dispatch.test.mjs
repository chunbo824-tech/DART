import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {Dispatch,digest} from './dispatch.mjs';
import {advisorRelay} from './advisor.mjs';
import {queryWindow} from './window.mjs';

function fixture(t){
 const cwd=mkdtempSync(join(tmpdir(),'dart-test-'));
 const file=join(cwd,'db');
 const d=new Dispatch(file);
 t.after(()=>{d.close();rmSync(cwd,{recursive:true,force:true})});
 const g={cwd,instance:'i',project:'p',task:'a',generation:1,handoff:'h',host:'host',session:'s',sha256:digest('body')};
 const next={...g,handoff:'h2',generation:2};
 const thread={cwd,projectId:'p',ephemeral:false,id:'T'};
 const start={id:1,method:'thread/start',params:{cwd,projectId:'p',ephemeral:false}};
 const turn={id:2,method:'turn/start',params:{threadId:'T',input:[{type:'text',text:'body'}]}};
 d.authorize(g);
 return {d,g,next,start,turn,thread,file};
}
test('parallel tasks and handoff collisions before reservation',t=>{
 const {d,g}=fixture(t);
 assert.equal(d.authorize(g),'existing');
 assert.throws(()=>d.authorize({...g,task:'b'}),/handoff_conflict/);
 assert.throws(()=>d.authorize({...g,handoff:'y'}),/stale/);
 const b={...g,task:'b',handoff:'y'};
 d.authorize(b);
 assert.ok(d.reserve(b).fresh && d.reserve(g).fresh);
});
test('revoke, monotonic generations and wrong peer',t=>{
 const {d,g,next}=fixture(t);
 for(const key of ['host','session','instance','project','task','sha256'])
   assert.throws(()=>d.reserve({...g,[key]:digest('bad')}),/not_authorized/);
 d.revoke(g);
 assert.throws(()=>d.authorize(g),/stale/);
 d.authorize(next);
 assert.equal(d.revoke(g),false);
 assert.throws(()=>d.reserve(g),/not_authorized/);
 assert.ok(d.reserve(next).fresh);
});
test('manual channel and native channel exclude each other',t=>{
 const {d,g,start}=fixture(t);
 const {fence}=d.reserve(g,'manual');
 assert.equal(d.reserve(g).fresh,false);
 assert.throws(()=>d.send(g,fence,start,assert.fail),/wrong_writer/);
});
test('ambiguous write survives restart and revocation',t=>{
 const {d,g,next,start,file}=fixture(t);
 const {fence}=d.reserve(g);
 assert.throws(()=>d.send(g,fence,start,()=>{throw Error('disconnect')}),/disconnect/);
 const r=new Dispatch(file);
 try{
 assert.equal(r.lookup(g).phase,'creating');
 assert.equal(r.reserve(g,'manual').fresh,false);
 assert.throws(()=>r.send(g,fence,start,assert.fail),/duplicate/);
 r.revoke(g);
 assert.throws(()=>r.authorize(next),/reconciliation/);
 assert.throws(()=>r.confirm(g,{id:'guess'},'ok'),/unbound/);
 }finally{r.close()}
});
test('writer, project, acknowledgement and payload conflicts',t=>{
 const {d,g,start,turn,thread}=fixture(t);
 const {fence}=d.reserve(g);
 assert.throws(()=>d.send(g,'bad',start,assert.fail),/wrong_writer/);
 assert.throws(()=>d.send(g,fence,{...start,params:{...start.params,projectId:'bad'}},assert.fail),/target/);
 d.send(g,fence,start,()=>{});
 const record=th=>d.record(g,fence,start.method,{thread:th});
 assert.throws(()=>record({...thread,ephemeral:true}),/wrong_receipt/);
 record(thread);
 assert.throws(()=>record({...thread,id:'wrong'}),/receipt_conflict/);
 for(const change of [{threadId:'other'},{input:[{type:'text',text:'tampered'}]}])
   assert.throws(()=>d.send(g,fence,{...turn,params:{...turn.params,...change}},assert.fail),/payload/);
 d.revoke(g);
 assert.throws(()=>d.send(g,fence,turn,assert.fail),/not_authorized/);
});
test('independent readback before generation advance and duplicate thread rejection',async t=>{
 const {d,g,next,start,turn,thread,file}=fixture(t);
 const {fence}=d.reserve(g);
 d.send(g,fence,start,()=>{});
 d.record(g,fence,start.method,{thread});
 d.send(g,fence,turn,()=>{});
 d.record(g,fence,turn.method,{turn:{id:'v'}});
 const v={id:'v',status:'completed',items:[{type:'userMessage',content:turn.params.input},{type:'agentMessage',text:'ok'}]};
 const confirm=(x,ack='ok')=>d.confirm(g,{...thread,turns:[x]},ack);
 assert.throws(()=>confirm({...v,id:'other'}),/unconfirmed/);
 assert.throws(()=>confirm(v,'fake'),/receipt_mismatch/);
 assert.equal(confirm(v).phase,'received');
 const proof={...g,visible:true,thread:'T',window:'visible-id'};
 assert.equal((await queryWindow(d,g)).outcome,'unknown');
 assert.equal((await queryWindow(d,g,()=>{throw Error()})).outcome,'unknown');
 for(const change of [{host:'other'},{thread:'wrong'},{project:'bad'},{visible:false},{cwd:'wrong'},{instance:'wrong'}])
   assert.equal((await queryWindow(d,g,()=>({...proof,...change}))).outcome,'unknown');
 assert.equal((await queryWindow(d,g,()=>proof)).window.window_id,'visible-id');
 d.authorize(next);
 const f=d.reserve(next).fence;
 d.send(next,f,start,()=>{});
 assert.throws(()=>d.record(next,f,start.method,{thread}),/UNIQUE/);
 const r=new Dispatch(file);
 try{assert.equal(r.lookup(g).receipt,digest('ok'))}finally{r.close()}
});
test('upstream reply loss retains id, no resume or duplicate',t=>{
 const {d,g,thread,start}=fixture(t);
 const sent=[],out=[];
 const a=advisorRelay(d,g,m=>sent.push(m),m=>{if(m.result)throw Error('lost');out.push(m)});
 a.request({method:'thread/resume',id:0});
 a.request(start);
 assert.throws(()=>a.response({id:1,result:{thread}}),/lost/);
 assert.equal(d.lookup(g).thread,'T');
 a.request({...start,id:3});
 assert.equal(sent.length,1);
 assert.match(out[1].error.message,/already_reserved/);
});
test('four independent processes elect one sender',async t=>{
 const {g,file}=fixture(t);
 const code="import {Dispatch} from '"+new URL('./dispatch.mjs',import.meta.url).href+"';const d=new Dispatch(process.argv[1]);console.log(d.reserve(JSON.parse(process.argv[2])).fresh);d.close()";
 const rows=await Promise.all(Array.from({length:4},()=>promisify(execFile)(process.execPath,['--input-type=module','-e',code,file,JSON.stringify(g)],{windowsHide:true})));
 assert.equal(rows.filter(r=>r.stdout.trim()==='true').length,1);
});
