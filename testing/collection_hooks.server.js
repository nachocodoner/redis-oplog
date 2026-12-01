import { assert } from 'chai';
import { Mongo } from 'meteor/mongo';
import manager from 'meteor/cultofcoders:redis-oplog/lib/redis/RedisSubscriptionManager';

describe('Collection hooks and Redis observers', function () {
    it('delivers an optimistic write from a read hook behind a concurrent recovery snapshot', async function () {
        this.timeout(10000);
        const name = 'nested_write_during_recovery';
        const rows = Mongo.getCollection(name) || new Mongo.Collection(name);
        const raw = rows.rawCollection();
        await raw.deleteMany({});
        await raw.insertOne({ _id: 'row', value: 0 });

        const visible = new Map();
        const events = [];
        let removed;
        const removal = new Promise(resolve => { removed = resolve; });
        const handle = await rows.find({}).observeChanges({
            added(id, fields) { visible.set(id, fields.value); },
            changed(id, fields) { visible.set(id, fields.value); events.push('changed'); },
            removed(id) { visible.delete(id); events.push('removed'); removed(); },
        });
        const subscriber = handle._multiplexer._observeDriver.redisSubscriber;
        const cursor = subscriber.observableCollection.cursor;
        const fetch = cursor.fetchAsync;
        const previousMode = manager.concurrentObserverRecovery;
        const hook = rows.after.findOne(async (userId, selector, options, doc) => {
            if (doc?._id === 'row') await rows.removeAsync('row', { optimistic: true });
        });
        let enter, release, timer;
        const reading = new Promise(resolve => { enter = resolve; });
        const held = new Promise(resolve => { release = resolve; });
        try {
            manager.concurrentObserverRecovery = true;
            cursor.fetchAsync = async function () {
                const docs = await fetch.call(this);
                enter();
                await held;
                return docs;
            };
            const recovery = manager.recover(subscriber);
            await reading;
            await raw.updateOne({ _id: 'row' }, { $set: { value: 1 } });
            const update = manager.process(name, { e: 'u', d: { _id: 'row' }, f: ['value'] }, true);
            release();
            await Promise.race([
                Promise.all([recovery, update, removal]),
                new Promise((_, reject) => {
                    timer = setTimeout(() => reject(new Error('Nested optimistic removal did not reach the observer')), 5000);
                }),
            ]);
            assert.deepEqual(events, ['changed', 'removed']);
            assert.equal(visible.size, 0);
            assert.equal(await raw.countDocuments({}), 0);
        } finally {
            clearTimeout(timer);
            release();
            manager.concurrentObserverRecovery = previousMode;
            cursor.fetchAsync = fetch;
            hook.remove();
            await handle.stop();
            await raw.deleteMany({});
        }
    });

    for (const [route, options] of [
        ['collection', {}],
        ['channel', { channel: 'hooks-channel' }],
        ['namespace', { namespace: 'hooks-namespace' }],
    ]) {
        const collection = new Mongo.Collection('test_redis_collection_hooks_' + route);

        it('runs each CRUD hook once and delivers changes on the ' + route + ' route', async function () {
            await collection.removeAsync({}, options);
            const calls = [];
            const hooks = [];
            const events = [];
            const handle = await collection.find({}, options).observeChanges({
                added(id, fields) { events.push(['added', id, fields]); },
                changed(id, fields) { events.push(['changed', id, fields]); },
                removed(id) { events.push(['removed', id]); },
            });
            try {
                for (const operation of ['insert', 'update', 'remove']) {
                    for (const timing of ['before', 'after']) {
                        hooks.push(collection[timing][operation](() => { calls.push(timing + '.' + operation); }));
                    }
                }
                const writeOptions = { ...options, optimistic: true };
                const id = await collection.insertAsync({ someData: true }, writeOptions);
                await collection.updateAsync(id, { $set: { someData: false } }, writeOptions);
                await collection.removeAsync(id, writeOptions);
                assert.deepEqual(calls, [
                    'before.insert', 'after.insert', 'before.update', 'after.update', 'before.remove', 'after.remove',
                ]);
                assert.deepEqual(events, [
                    ['added', id, { someData: true }], ['changed', id, { someData: false }], ['removed', id],
                ]);
            } finally {
                await handle.stop();
                for (const hook of hooks) hook.remove();
                await collection.removeAsync({}, options);
            }
        });
    }
});
