import {EtcdProvider} from '../host/etcd-provider.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {setImmediate as turn} from 'node:timers/promises';

const ticket={lockId:1,actorId:2,actorGeneration:3};
const signal=new AbortController().signal;

test('missing executable settles and returns process capacity',{timeout:3000},async()=>{
  const p=new EtcdProvider({binary:'/nonexistent/actor_grant',limit:1,env:{}});
  await assert.rejects(p.acquire(ticket,signal),{code:'E_PROVIDER_CLOSED'});
  await turn();
  await turn();
  await assert.rejects(p.acquire(ticket,signal),{code:'E_PROVIDER_CLOSED'});
});
test('abort and invalid incarnations fail before spawning',async()=>{
  const p=new EtcdProvider({binary:'/nonexistent/actor_grant',env:{}});
  await assert.rejects(p.acquire(ticket,AbortSignal.abort()),{name:'AbortError'});
  await assert.rejects(p.acquire({...ticket,actorGeneration:2**32},signal),RangeError);
  await assert.rejects(p.publish({epoch:1n},0n,1n),{code:'E_STALE_HANDLE'});
  await assert.rejects(p.release({epoch:1n}),{code:'E_STALE_HANDLE'});
});
