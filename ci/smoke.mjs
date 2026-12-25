import assert from 'node:assert/strict';
import { encode, decode } from '../src/codec.ts';

const shared = { count: 42n };
const result = decode(encode({ left: shared, right: shared }));
assert.deepEqual(result.left, shared);
assert.equal(result.left, result.right);
assert.throws(() => decode('invalid'), /Invalid serialized value/);
