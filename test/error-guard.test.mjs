import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RayError, isRayError,
} from 'ray-typescript/errors';
import { isRayError as fromRoot } from 'ray-typescript';

test('isRayError matches the public class and code', () => {
  assert.equal(fromRoot, isRayError);
  const error = new RayError('GET_TIMEOUT', 'Object unavailable');
  assert.ok(isRayError(error));
  assert.ok(isRayError(error, 'GET_TIMEOUT'));
  assert.ok(isRayError(error, 'different', 'GET_TIMEOUT'));
  assert.equal(isRayError(error, 'different'), false);
  assert.equal(isRayError({ code: 'GET_TIMEOUT' }), false);
  assert.equal(isRayError(null), false);
});
