import {readFileSync,writeFileSync} from 'node:fs';
import {compileAttoScalarV1} from '../actor-host/src/atto-scalar-v1.mjs';
const source=readFileSync('actor-host/tests/fixtures/coordination/balance.atto','utf8');
writeFileSync('target/balance.mjs',compileAttoScalarV1(source));
