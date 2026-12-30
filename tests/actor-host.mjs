import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {EtcdProvider} from '../host/etcd-provider.mjs';
const {ActorCoordination}=await import(pathToFileURL(resolve(process.env.ATTO_ACTOR_HOST)));
const provider=(node,ttl=15)=>new EtcdProvider({
  binary:resolve('target/debug/examples/actor_grant'),ttl,
  env:{ATTO_NAMESPACE:'actor-host',ATTO_TLS_DIR:process.env.ATTO_FIXTURES,
       ATTO_CLUSTER_ID:process.env.ATTO_CLUSTER_ID,ATTO_ENDPOINTS:'https://127.0.0.1:1237'+node}
});
const job=(operationId,lockId=42)=>({actorId:1,actorGeneration:operationId,operationId,lockId,bytes:8});
const first=new ActorCoordination(1,provider(1,2));
const second=new ActorCoordination(2,provider(2));
const wait=()=>{let resolve;const promise=new Promise(done=>{resolve=done;});return {promise,resolve};};
const started=wait(),resume=wait();
let revision;
const stale=first.run(job(1),async write=>{
  started.resolve();
  await resume.promise;
  return write(revision,99n);
});
await started.promise;
await assert.rejects(second.run(job(2),()=>assert.fail()),{code:'E_BUSY'});
const until=Date.now()+20000;
for(;;){
  try {revision=await second.run(job(3),write=>write(0n,35n));break;}
  catch(e){if(e.code!=='E_BUSY'||Date.now()>until)throw e;await delay(300);}
}
resume.resolve();
await assert.rejects(stale,e=>e.code==='E_COORDINATION_OUTCOME_UNKNOWN'&&e.cause?.code==='E_STALE_WRITE');
assert.ok(revision>0n);
const next=await second.run(job(4),write=>write(revision,65n));
assert.ok(next>revision);
console.log('actor host verified contention, takeover, stale rejection and conditional publication');
const gate=wait(),arrived=wait(),p=provider(3);
const late=new ActorCoordination(3,{
  async acquire(ticket,signal){const g=await p.acquire(ticket,signal);arrived.resolve();await gate.promise;return g;},
  publish:p.publish.bind(p),release:p.release.bind(p)
});
const cancelled=late.run(job(5,43),()=>assert.fail());
await arrived.promise;
late.retire(1,5);
gate.resolve();
await assert.rejects(cancelled,{name:'AbortError'});
await second.run(job(6,43),write=>write(0n,7n));
console.log('actor host verified retirement during acquisition and immediate reacquisition');
