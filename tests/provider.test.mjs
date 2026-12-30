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

import {TransferProvider} from '../host/transfer.mjs';
import {mkdtempSync,writeFileSync,rmSync,existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';

const request={operationId:11n,owner:4n,from:1n,to:2n};
test('transfer validates identities, amounts and cancellation before spawning',async()=>{
  const provider=new TransferProvider({binary:'/nonexistent/transfer',env:{}});
  for (const patch of [{owner:0n},{operationId:1n<<128n},{to:1n},{from:1n<<64n}])
    await assert.rejects(provider.transfer({...request,...patch},5n),RangeError);
  await assert.rejects(provider.transfer(request,1n<<63n),RangeError);
  await assert.rejects(provider.transfer(request,1n,AbortSignal.abort()),{name:'AbortError'});
  await assert.rejects(provider.resolve(request,1n),{code:'E_COORDINATION_OUTCOME_UNKNOWN'});
});

test('in-flight cancellation settles the original intent and releases capacity',{timeout:10000},async t=>{
  const dir=mkdtempSync(join(tmpdir(),'atto-cancel-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const binary=join(dir,'child');
  writeFileSync(binary,`#!/bin/sh
case "$1" in
  transfer) touch "$READY"; exec sleep 20 ;;
  cancel) test "$*" = 'cancel 11 4 1 2 5' || exit 1; echo committed 71 ;;
  resolve) echo aborted ;;
esac
`,{mode:0o700});
  const ready=join(dir,'ready');
  const provider=new TransferProvider({binary,limit:1,env:{READY:ready,PATH:'/usr/bin:/bin'}});
  const controller=new AbortController();
  t.after(()=>controller.abort());
  const result=provider.transfer(request,5n,controller.signal);
  for(let i=0;i<200&&!existsSync(ready);i++)await delay(10);
  assert.ok(existsSync(ready));
  await assert.rejects(provider.transfer(request,5n),{code:'E_CAPACITY'});
  controller.abort();
  assert.equal(await result,71n);
  await assert.rejects(provider.resolve(request,5n),{code:'E_TRANSACTION_ABORTED'});
});
