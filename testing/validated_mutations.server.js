import assert from 'node:assert/strict';
import { Mongo } from 'meteor/mongo';

describe('Restricted collection write decisions', function () {
    // Exercise the installed validator methods with an in-memory persistence spy.
    for (const [name, args] of [
        ['insert', [{ _id: 'row' }, null]],
        ['update', [{ _id: 'row' }, { $set: { label: 'new' } }, {}]],
        ['remove', [{ _id: 'row' }]],
    ]) {
        it('awaits deny and allow decisions before ' + name, async function () {
            const rules = { deny: [], allow: [] };
            const calls = [];
            const target = {
                _validators: { [name]: rules, fetchAllFields: true },
                _collection: { findOneAsync: async () => ({ _id: 'row' }) },
                [name + 'Async']: async () => { calls.push('write'); },
            };
            const method = '_validated' + name[0].toUpperCase() + name.slice(1) + 'Async';
            const validate = () => Mongo.Collection.prototype[method].call(target, 'test-user', ...args);
            let allow = false, deny = false;
            rules.deny.push(async () => { calls.push('deny'); return deny; });
            rules.allow.push(async () => { calls.push('allow'); return allow; });

            await assert.rejects(validate, error => error.error === 403);
            assert.deepEqual(calls.splice(0), ['deny', 'allow']);
            allow = true;
            deny = true;
            await assert.rejects(validate, error => error.error === 403);
            assert.deepEqual(calls.splice(0), ['deny']);
            deny = false;
            await validate();
            assert.deepEqual(calls.splice(0), ['deny', 'allow', 'write']);

            const failure = new Error('rule unavailable');
            rules.deny.unshift(async () => { throw failure; });
            await assert.rejects(validate, error => error === failure);
            assert.deepEqual(calls, []);
        });
    }
});
