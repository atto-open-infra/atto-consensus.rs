import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
const run=promisify(execFile);
const error=(code,operationId)=>Object.assign(new Error(code),{code,operationId});

export class TransferProvider {
  #binary; #env; #active=0; #limit;
  constructor({binary,env,limit=16}) {
    if(!Number.isInteger(limit)||limit<1||limit>128) throw new RangeError("invalid transfer limit");
    this.#binary=binary; this.#env={...env}; this.#limit=limit;
  }

  async #invoke(mode,request,amount,signal) {
    const {operationId,owner,from,to}=request;
    for(const value of [operationId,owner,from,to,amount])
      if(typeof value!=='bigint'||value<=0n) throw new RangeError('positive integer required');
    if(operationId>=1n<<128n||[owner,from,to].some(n=>n>=1n<<64n)||from===to||amount>=1n<<63n)
      throw new RangeError('invalid transfer');
    signal?.throwIfAborted();
    if(this.#active>=this.#limit) throw error("E_CAPACITY",operationId);
    this.#active++;
    try {
      const args=[operationId,owner,from,to,amount].map(String);
      const dispatch=async (command,abort)=>{
        const {stdout}=await run(this.#binary,[command,...args],{
          env:this.#env,signal:abort,timeout:30000,maxBuffer:128,killSignal:'SIGKILL'
        });
        return stdout.trim();
      };
      let reply;
      try {
        reply=await dispatch(mode,signal);
      } catch {
        // A dead client cannot prove absence. Fence a late transaction with a
        // durable abort decision. Process death also stops lease renewal.
        if(!signal?.aborted) throw error('E_COORDINATION_OUTCOME_UNKNOWN',operationId);
        try { reply=await dispatch('cancel'); }
        catch {throw error('E_COORDINATION_OUTCOME_UNKNOWN',operationId);}
      }
      if(reply==='mismatch') throw error('E_OPERATION_MISMATCH',operationId);
      if(reply==='aborted') throw error('E_TRANSACTION_ABORTED',operationId);
      if(/^committed [1-9][0-9]*$/.test(reply)){
        const revision=BigInt(reply.slice(10));
        if(revision<1n<<63n)return revision;
      }
      throw error('E_COORDINATION_OUTCOME_UNKNOWN',operationId);
    } finally {this.#active--;}
  }
  transfer(request,amount,signal){return this.#invoke('transfer',request,amount,signal);}
  resolve(request,amount){return this.#invoke('resolve',request,amount);}
  cancelOrResolve(request,amount){return this.#invoke('cancel',request,amount);}
}
