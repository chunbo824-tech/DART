// Only the authenticated DART host may install grants or provide a transport.
// Never accept a database path, peer identity or generation from a model.
import { DatabaseSync } from 'node:sqlite';
import { createHash, randomUUID } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { isAbsolute } from 'node:path';

function requireValue(ok, code) {
  if (!ok) throw new Error(code);
}
function valid(s) {
  return typeof s==='string' && s.length>0 && s.length<=512 && s.trim()===s && !s.includes('\0');
}
function path(s) {
  requireValue(typeof s==='string' && isAbsolute(s),'invalid_root');
  return realpathSync.native(s);
}
export function digest(text) {
  requireValue(typeof text==='string' && text.length>0,'empty_package');
  return createHash('sha256').update(text,'utf8').digest('hex');
}
function identity(g) {
  const {instance,project,task,session,host,handoff,generation,sha256}=g;
  requireValue([instance,project,task,session,host,handoff].every(valid),'invalid_identity');
  requireValue(Number.isSafeInteger(generation)&&generation>0,'invalid_generation');
  requireValue(typeof sha256==='string' && /^[0-9a-f]{64}$/.test(sha256),'invalid_digest');
  const key=JSON.stringify([instance,project,task]);
  return {key, binding: JSON.stringify([key,session,host,handoff,generation,sha256,path(g.cwd)])};
}
export class Dispatch {
  #db;
  constructor(filename) {
    requireValue(isAbsolute(filename),'invalid_journal');
    this.#db=new DatabaseSync(filename);
    this.#db.exec(`PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL;
      CREATE TABLE IF NOT EXISTS dart_bindings (handoff TEXT PRIMARY KEY,binding TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS dart_grants (
        scope TEXT PRIMARY KEY, generation INTEGER NOT NULL, armed INTEGER NOT NULL, binding TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS dart_deliveries (
        handoff TEXT PRIMARY KEY, scope TEXT NOT NULL, binding TEXT NOT NULL UNIQUE,
        phase TEXT NOT NULL, fence TEXT NOT NULL UNIQUE, channel TEXT NOT NULL,
        thread TEXT UNIQUE, turn TEXT UNIQUE, receipt TEXT);
      CREATE INDEX IF NOT EXISTS dart_by_task ON dart_deliveries(scope,phase);`);
  }
  close(){ this.#db.close(); }
  #atomic(fn) {
    this.#db.exec('BEGIN IMMEDIATE');
    try {const value=fn(); this.#db.exec('COMMIT'); return value;}
    catch(e){this.#db.exec('ROLLBACK'); throw e;}
  }
  #row(g) {
    const r=this.#db.prepare('SELECT * FROM dart_deliveries WHERE handoff=?').get(g.handoff);
    if(r)requireValue(r.binding===identity(g).binding,'handoff_conflict');
    return r;
  }
  #grant(g) {
    const {key,binding}=identity(g);
    const row=this.#db.prepare('SELECT * FROM dart_grants WHERE scope=?').get(key);
    requireValue(row?.armed===1 && row.binding===binding,'not_authorized');
  }
  authorize(g) {
    const {key,binding}=identity(g);
    return this.#atomic(()=>{
      this.#row(g);
      const existing=this.#db.prepare('SELECT binding FROM dart_bindings WHERE handoff=?').get(g.handoff);
      requireValue(!existing || existing.binding===binding,'handoff_conflict');
      const old=this.#db.prepare('SELECT * FROM dart_grants WHERE scope=?').get(key);
      if(old?.binding===binding && old.armed)return 'existing';
      requireValue(!old || old.generation<g.generation,'stale_or_conflicting_grant');
      const pending=this.#db.prepare("SELECT 1 FROM dart_deliveries WHERE scope=? AND phase!='received'").get(key);
      requireValue(!pending,'reconciliation_required');
      this.#db.prepare('INSERT OR IGNORE INTO dart_bindings VALUES(?,?)').run(g.handoff,binding);
      this.#db.prepare('INSERT OR REPLACE INTO dart_grants VALUES(?,?,1,?)').run(key,g.generation,binding);
      return 'armed';
    });
  }
  revoke(g) {
    const {key,binding}=identity(g);
    return this.#db.prepare('UPDATE dart_grants SET armed=0 WHERE scope=? AND binding=?').run(key,binding).changes===1;
  }
  lookup(g) {
    const r=this.#row(g);
    if(!r)return null;
    return {phase:r.phase,channel:r.channel,thread:r.thread,turn:r.turn,receipt:r.receipt};
  }
  reserve(g,channel='native') {
    requireValue(['native','manual'].includes(channel),'bad_channel');
    return this.#atomic(()=>{
      this.#grant(g);
      const r=this.lookup(g);
      if(r)return {fresh:false,record:r};
      const {key,binding}=identity(g), fence=randomUUID();
      this.#db.prepare("INSERT INTO dart_deliveries VALUES(?,?,?,'reserved',?,?,NULL,NULL,NULL)")
        .run(g.handoff,key,binding,fence,channel);
      return {fresh:true,fence};
    });
  }
  // The reservation is durable before any synchronous transport write.
  // Ambiguous sends never release it. Later grants cannot revive it.
  send(g,fence,request,write) {
    const m=structuredClone(request);
    const first=m.method==='thread/start';
    requireValue(first || m.method==='turn/start','method_refused');
    this.#atomic(()=>{
      this.#grant(g);
      const r=this.#row(g);
      requireValue(r && r.channel==='native' && r.fence===fence,'wrong_writer');
      requireValue(r.phase===(first?'reserved':'created'),'duplicate_or_unresolved');
      if(first) {
        requireValue(path(m.params.cwd)===path(g.cwd) && m.params.projectId===g.project &&
          m.params.ephemeral===false,'target_mismatch');
      }else{
        const input=m.params.input;
        requireValue((m.params.cwd==null || path(m.params.cwd)===path(g.cwd)) &&
          m.params.threadId===r.thread && Array.isArray(input) && input.length===1 &&
          input[0].type==='text' && digest(input[0].text)===g.sha256,'payload_mismatch');
      }
      this.#db.prepare('UPDATE dart_deliveries SET phase=? WHERE fence=?')
        .run(first?'creating':'sending',fence);
    });
    // Serialize the final authorization check with revocation. Never wait for a reply here.
    this.#atomic(()=>{
      this.#grant(g);
      write(m);
    });
  }
  record(g,fence,method,result) {
    return this.#atomic(()=>{
      const r=this.#row(g);
      requireValue(r && r.fence===fence && r.channel==='native','wrong_writer');
      const first=method==='thread/start';
      requireValue(first || method==='turn/start','method_refused');
      const v=first?result.thread:result.turn;
      requireValue(valid(v?.id),'missing_id');
      if(first)requireValue(v.projectId===g.project && path(v.cwd)===path(g.cwd)
          && v.ephemeral===false,'wrong_receipt');
      const old=first?r.thread:r.turn;
      if(old){requireValue(old===v.id,'receipt_conflict');return this.lookup(g);}
      requireValue(r.phase===(first?'creating':'sending'),'unexpected_reply');
      this.#db.prepare(first?"UPDATE dart_deliveries SET phase='created',thread=? WHERE fence=?":
        "UPDATE dart_deliveries SET phase='started',turn=? WHERE fence=?").run(v.id,fence);
      return this.lookup(g);
    });
  }
  confirm(g,thread,expectedReply) {
    return this.#atomic(()=>{
      const r=this.#row(g);
      requireValue(r && ['started','received'].includes(r.phase) && r.thread===thread.id &&
        g.project===thread.projectId && path(g.cwd)===path(thread.cwd) && thread.ephemeral===false,'unbound');
      const turns=thread.turns.filter(x=>x.id===r.turn);
      requireValue(turns.length===1 && turns[0].status==='completed','unconfirmed');
      const items=turns[0].items;
      const users=items.filter(i=>i.type==='userMessage');
      const replies=items.filter(i=>i.type==='agentMessage');
      requireValue(users.length===1 && users[0].content.length===1 &&
        users[0].content[0].type==='text' && digest(users[0].content[0].text)===g.sha256 &&
        replies.length===1 && replies[0].text===expectedReply,'receipt_mismatch');
      const hash=digest(expectedReply);
      requireValue(!r.receipt || r.receipt===hash,'receipt_conflict');
      this.#db.prepare("UPDATE dart_deliveries SET phase='received',receipt=? WHERE fence=?").run(hash,r.fence);
      return this.lookup(g);
    });
  }
}
