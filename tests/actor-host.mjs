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

const {spawnNodeActor}=await import('../actor-host/src/actor-host.node.mjs');
const {execFile}=await import('node:child_process');
const native=(balance,delta)=>new Promise((resolve,reject)=>{
  const child=execFile('target/balance',[],{timeout:3000,maxBuffer:128},(err,out)=>{
    if(err)return reject(err);
    if(!/^-?[0-9]+\n$/.test(out))return reject(new Error('invalid native reply'));
    resolve(BigInt(out.trim()));
  });
  child.stdin.on('error',reject);
  child.stdin.end(balance+' '+delta+'\n');
});
const actor=spawnNodeActor({moduleUrl:new URL('../target/balance.mjs',import.meta.url),exportName:'main',mode:'call'});
let jsRevision;
try {
  await actor.ready;
  const {apply}=await import('../target/update.mjs');
  jsRevision=await apply(second,job(7),actor,10n);
  assert.ok(jsRevision>next);
  await assert.rejects(apply(second,job(8),actor,(1n<<63n)-1n),/OVERFLOW/);
} finally {
  await actor.close();
}
const third=new ActorCoordination(4,provider(3));
await third.run(job(9),async (write,signal,snapshot)=>{
  const point=await snapshot();
  assert.deepEqual(point,{revision:jsRevision,value:75n});
  const updated=await native(point.value,-15n);
  assert.equal(updated,60n);
  signal.throwIfAborted();
  return write(point.revision,updated);
});
await assert.rejects(third.run(job(10),async (write,signal,snapshot)=>{
  const point=await snapshot();
  return write(point.revision,await native(point.value,(1n<<63n)-1n));
}),{code:3});
await second.run(job(11),async (_write,_signal,snapshot)=>{
  assert.equal((await snapshot()).value,60n);
});
console.log('compiled transaction entry, Worker actor and native Mini balance 65 -> 75 -> 60 verified, both overflows rejected');

const {TransferProvider}=await import('../host/transfer.mjs');
const {transfer}=await import('../target/transfer.mjs');
const transfers=(node,binary=resolve('target/debug/examples/transfer'))=>new TransferProvider({
  binary,
  env:{ATTO_NAMESPACE:'actor-host',ATTO_TLS_DIR:process.env.ATTO_FIXTURES,
       ATTO_CLUSTER_ID:process.env.ATTO_CLUSTER_ID,ATTO_ENDPOINTS:'https://127.0.0.1:1237'+node}
});
const request={operationId:101n,owner:1n,from:42n,to:43n};
const peer=transfers(2);
await assert.rejects(peer.resolve(request,10n),{code:'E_COORDINATION_OUTCOME_UNKNOWN'});
// Simulate process death between durable commit and delivery of the reply.
const {writeFileSync}=await import('node:fs');
const dropReply=resolve('target/drop-reply');
writeFileSync(dropReply,'#!/bin/sh\ntarget/debug/examples/transfer "$@" >/dev/null || exit 1\nexit 42\n',{mode:0o700});
await assert.rejects(transfer(transfers(1,dropReply),request,10n),{code:'E_COORDINATION_OUTCOME_UNKNOWN'});
const decision=await peer.resolve(request,10n);
assert.equal(await transfer(transfers(3),request,10n),decision);
assert.equal(await peer.cancelOrResolve(request,10n),decision);
await assert.rejects(transfer(peer,request,11n),{code:'E_OPERATION_MISMATCH'});
const cancelledRequest={...request,operationId:102n};
await assert.rejects(peer.cancelOrResolve(cancelledRequest,2n),{code:'E_TRANSACTION_ABORTED'});
await assert.rejects(transfer(transfers(1),cancelledRequest,2n),{code:'E_TRANSACTION_ABORTED'});
await assert.rejects(transfer(peer,{...request,operationId:103n},99n),{code:'E_TRANSACTION_ABORTED'});
for(const [key,value] of [[42,50n],[43,17n]]){
  await second.run(job(key,key),async (_write,_signal,snapshot)=>{
    assert.deepEqual(await snapshot(),{revision:decision,value});
  });
}
console.log('compiled affine transfer, shared revision, replay, mismatch, cancellation and insufficient funds verified');
