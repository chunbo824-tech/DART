// readVisible is an authenticated host reader, never the model or a thread/list guess.
// Only expose the read half of WindowEndpoint. A missing response is not proof of absence.
export async function queryWindow(store, grant, readVisible) {
  const g=Object.freeze({...grant});
  const unknown={outcome:'unknown'};
  const row=store.lookup(g);
  if(!row?.thread || row.phase!=='received' || !row.receipt || !readVisible)return unknown;
  let proof;
  try { proof=await readVisible(g.host,row.thread); }
  catch {return unknown;}
  if(!proof || proof.visible!==true || proof.host!==g.host || proof.thread!==row.thread ||
     proof.project!==g.project || proof.cwd!==g.cwd || proof.instance!==g.instance ||
     typeof proof.window!=='string' || !proof.window.trim())return unknown;
  return {outcome:'found',window:{window_id:proof.window,handoff_id:g.handoff,
    target_session_id:g.session,project_id:g.project,cwd:g.cwd,package_digest:g.sha256,visible:true}};
}
