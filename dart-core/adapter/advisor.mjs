// Trusted caller supplies one approved grant per Advisor session and transport.
export function advisorRelay(store, grant, write, reply) {
  const g=Object.freeze({...grant});
  let fence;
  const pending=new Map();
  const used=new Set();
  const refuse=(id,message)=>reply({id,error:{code:-32001,message}});
  return {
    request(m) {
      const {id,method}=m;
      if(id!==undefined){
        if(used.has(id))throw new Error('request_id_reuse');
        used.add(id);
      }
      if(['initialize','initialized','account/rateLimits/read','model/list'].includes(method))
        return write(m);
      if(!method)return write(m);
      if(!['thread/start','turn/start'].includes(method))return refuse(id,'method_refused');
      if(!Number.isSafeInteger(id) && !(typeof id==='string'&&id))throw new Error('request_id_missing');
      try {
        if(method==='thread/start') {
          const reservation=store.reserve(g);
          if(!reservation.fresh)return refuse(id,'already_reserved:'+reservation.record.phase);
          fence=reservation.fence;
        }
        store.send(g,fence,m,frame=>{
          pending.set(id,method);
          write(frame);
        });
      } catch(e) { refuse(id,e.message); }
    },
    response(m) {
      if(m.method || !pending.has(m.id))return reply(m);
      const method=pending.get(m.id);
      pending.delete(m.id);
      if(m.error)return reply(m);
      try { store.record(g,fence,method,m.result); }
      catch(e) { return refuse(m.id,e.message); }
      reply(m);
    }
  };
}
