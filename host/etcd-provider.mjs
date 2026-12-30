// Node host only. Never pass credentials, process handles or raw grants to a guest.
import {spawn} from 'node:child_process';
import {createInterface} from 'node:readline';

function failure(code) {
  return Object.assign(new Error(code),{code});
}
function int64(value) {
  if (typeof value !== 'bigint' || BigInt.asIntN(64,value)!==value)
    throw new TypeError('signed 64-bit bigint required');
  return value;
}

export class EtcdProvider {
  #binary; #env; #ttl; #active=0; #limit; #grants=new WeakMap();
  constructor({binary,env,ttl=15,limit=16}) {
    if (!Number.isInteger(ttl)||ttl<1||ttl>300||!Number.isInteger(limit)||limit<1||limit>128)
      throw new RangeError('invalid grant limits');
    this.#binary=binary;
    this.#env={...env};
    this.#ttl=ttl;
    this.#limit=limit;
  }

  async acquire(ticket,signal) {
    signal.throwIfAborted();
    if (this.#active>=this.#limit) throw failure('E_CAPACITY');
    const {lockId,actorId,actorGeneration}=ticket;
    for (const n of [lockId,actorId,actorGeneration])
      if(!Number.isSafeInteger(n)||n<=0) throw new RangeError('invalid identity');
    if(actorId>0xffffffff||actorGeneration>0xffffffff) throw new RangeError('owner overflow');
    const owner=(BigInt(actorId)<<32n)|BigInt(actorGeneration);
    const child=spawn(this.#binary,[String(lockId),String(owner),String(this.#ttl)],
      {env:this.#env,stdio:['pipe','pipe','ignore'],timeout:(this.#ttl+30)*1000,killSignal:'SIGKILL'});
    this.#active++;
    child.once('close',()=>{this.#active--;});
    const stopped=new Promise(resolve=>{
      const fail=()=>{resolve({done:true});child.kill('SIGKILL');};
      child.once('error',fail);
      child.stdin.once('error',fail);
      child.stdout.once('error',fail);
      child.once('close',()=>resolve({done:true}));
    });
    const lines=createInterface({input:child.stdout})[Symbol.asyncIterator]();
    async function rpc(command) {
      let timer;
      const timeout=new Promise(resolve=>{
        timer=setTimeout(()=>{resolve({done:true});child.kill('SIGKILL');},20000);
      });
      try {
        if(command)child.stdin.write(command+'\n');
        const {value,done}=await Promise.race([lines.next(),stopped,timeout]);
        if(done)throw failure('E_PROVIDER_CLOSED');
        return value;
      } finally {clearTimeout(timer);}
    }
    try {
      const reply=await rpc();
      if(reply==='busy')throw failure('E_BUSY');
      if(!/^grant [1-9][0-9]*$/.test(reply))throw failure('E_UNKNOWN_GRANT');
      const token=Object.freeze({epoch:BigInt(reply.slice(6))});
      this.#grants.set(token,{rpc,child,used:false});
      // The host checks cancellation again and releases late grants.
      return token;
    } catch(error) {child.stdin.end();throw error;}
  }

  async snapshot(grant) {
    const slot=this.#grants.get(grant);
    if(!slot||slot.used||slot.read)throw failure('E_STALE_HANDLE');
    slot.read=true;
    const reply=await slot.rpc('snapshot');
    const match=/^point ([0-9]+) (-?[0-9]+)$/.exec(reply);
    if(!match)throw failure('E_SNAPSHOT');
    return Object.freeze({revision:int64(BigInt(match[1])),value:int64(BigInt(match[2]))});
  }

  async publish(grant,revision,value) {
    const slot=this.#grants.get(grant);
    if(!slot||slot.used)throw failure('E_STALE_HANDLE');
    if(int64(revision)<0n) throw new RangeError('negative revision');
    int64(value);
    slot.used=true;
    const reply=await slot.rpc('write '+revision+' '+value);
    if(reply==='stale')throw failure('E_STALE_WRITE');
    if(!/^written [1-9][0-9]*$/.test(reply))throw failure('E_UNKNOWN_WRITE');
    return BigInt(reply.slice(8));
  }

  async release(grant) {
    const slot=this.#grants.get(grant);
    if(!slot)throw failure('E_STALE_HANDLE');
    this.#grants.delete(grant);
    try {
      const reply=await slot.rpc('release');
      if(reply!=='released'&&reply!=='expired') throw failure('E_UNKNOWN_RELEASE');
    } finally {slot.child.stdin.end();}
  }
}
