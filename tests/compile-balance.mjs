import {readFileSync,writeFileSync} from 'node:fs';
import {compileTransactionUpdateV1} from '../actor-host/src/transaction-update-v1.mjs';
const source=readFileSync('actor-host/tests/fixtures/coordination/update.atto','utf8');
const {entry,worker,scalarSource}=compileTransactionUpdateV1(source);
writeFileSync('target/update.mjs',entry);
writeFileSync('target/balance.mjs',worker);
writeFileSync('target/balance.atto',scalarSource);
