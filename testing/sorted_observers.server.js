import { assert } from 'chai';
import { Mongo } from 'meteor/mongo';
import { Config } from 'meteor/cultofcoders:redis-oplog';
import subscriptionManager from 'meteor/cultofcoders:redis-oplog/lib/redis/RedisSubscriptionManager';
import { LocalCollection } from 'meteor/minimongo';

const rows = new Mongo.Collection('sorted_observer_contract');

describe('Sorted observers', function () {
    beforeEach(() => rows.removeAsync({}));
    afterEach(() => rows.removeAsync({}));

    it('keeps a skip-only window equal to Mongo after writes on both sides of its boundary', async function () {
        const write = { optimistic: true };
        const cursor = rows.find({ active: true }, { skip: 1, sort: { rank: 1, _id: 1 }, projection: { label: 1 } });
        const visible = new Map();
        const handle = await cursor.observeChanges({
            added(id, fields) { visible.set(id, fields.label); },
            changed(id, fields) { visible.set(id, fields.label); },
            removed(id) { visible.delete(id); },
        });
        async function checkWindow() {
            const expected = (await cursor.fetchAsync()).map(doc => [doc._id, doc.label]).sort();
            assert.deepEqual([...visible].sort(), expected);
        }
        try {
            for (const [id, rank] of [['a', 1], ['b', 2], ['c', 3], ['first', 0]]) {
                await rows.insertAsync({ _id: id, active: true, label: id, rank }, write);
                await checkWindow();
            }
            await rows.updateAsync('first', { $set: { active: false } }, write);
            await checkWindow();
            await rows.updateAsync('first', { $set: { active: true } }, write);
            await checkWindow();
            await rows.removeAsync('first', write);
            await checkWindow();
            await rows.updateAsync('c', { $set: { rank: 0 } }, write);
            await checkWindow();
            await rows.updateAsync('a', { $set: { label: 'updated' } }, write);
            await checkWindow();
        } finally {
            await handle.stop();
        }
    });

    it('keeps dedicated ID routing for an unsorted skip-only window', async function () {
        const ids = ['one', 'two'];
        const cursor = rows.find({ _id: { $in: ids } }, { skip: 1, limit: 0 });
        const visible = new Set();
        const handle = await cursor.observeChanges({
            added(id) { visible.add(id); },
            removed(id) { visible.delete(id); },
        });
        try {
            // These writes reach this observer only through the per-ID channels.
            const options = { channel: 'another-channel', optimistic: true };
            for (const id of ids) {
                await rows.insertAsync({ _id: id }, options);
                assert.deepEqual([...visible], (await cursor.fetchAsync()).map(doc => doc._id));
            }
            assert.equal(visible.size, 1);
            await rows.removeAsync(ids.find(id => !visible.has(id)), options);
            assert.equal(visible.size, 0);
        } finally {
            await handle.stop();
        }
    });

    it('uses Redis for an unordered limit and tracks a change to an unprojected sort key', async function () {
        await rows.insertAsync({ _id: 'first', rank: 1, label: 'a' });
        await rows.insertAsync({ _id: 'second', rank: 2, label: 'b' });
        const cursor = rows.find({}, { sort: { rank: 1, _id: 1 }, limit: 1, fields: { label: 1 } });
        const visible = new Set();
        const additions = [];
        const handle = await cursor.observeChanges({
            added(id, fields) { visible.add(id); additions.push([id, fields]); },
            removed(id) { visible.delete(id); },
        });
        try {
            assert.equal(handle._multiplexer._observeDriver.constructor.name, 'RedisOplogObserveDriver');
            assert.deepEqual([...visible], ['first']);
            await rows.updateAsync('second', { $set: { rank: 0 } }, { optimistic: true });
            assert.deepEqual([...visible], ['second']);
            assert.deepEqual(await cursor.fetchAsync(), [{ _id: 'second', label: 'b' }]);
            await rows.removeAsync('second', { optimistic: true });
            assert.deepEqual([...visible], ['first']);
            assert.deepEqual(additions, [
                ['first', { label: 'a' }],
                ['second', { label: 'b' }],
                ['first', { label: 'a' }],
            ]);
        } finally {
            await handle.stop();
        }
    });

    for (const customization of ['transform', 'findOne hook']) {
        it('retains the collection ' + customization + ' when refilling a projected one-row window', async function () {
            const name = 'window_refill_' + (customization === 'transform' ? 'transform' : 'hook');
            const options = customization === 'transform'
                ? { transform(doc) { return { ...doc, label: doc.label.toUpperCase() }; } }
                : {};
            const collection = Mongo.getCollection(name) || new Mongo.Collection(name, options);
            const hook = customization === 'findOne hook' && collection.after.findOne((user, selector, options, doc) => {
                if (doc?.label) doc.label = doc.label.toUpperCase();
            });
            let handle;
            try {
                await collection.rawCollection().deleteMany({});
                await collection.rawCollection().insertMany([{ _id: 'a', label: 'one' }, { _id: 'b', label: 'two' }]);
                const added = new Map();
                const cursor = collection.find({}, { fields: { label: 1 }, sort: { _id: 1 }, limit: 1 });
                handle = await cursor.observeChanges({ added(id, fields) { added.set(id, fields); } });
                await collection.removeAsync('a', { optimistic: true });
                assert.deepEqual(added.get('b'), { label: 'TWO' });
            } finally {
                if (handle) await handle.stop();
                if (hook) hook.remove();
                await collection.rawCollection().deleteMany({});
            }
        });
    }

    it('uses a prototype-wide findOneAsync wrapper to refill a projected window', async function () {
        await rows.rawCollection().insertMany([{ _id: 'a', label: 'one' }, { _id: 'b', label: 'two' }]);
        const prototype = Mongo.Collection.prototype;
        const findOne = prototype.findOneAsync;
        const added = new Map();
        let handle;
        try {
            prototype.findOneAsync = async function (...args) {
                const doc = await findOne.apply(this, args);
                if (this === rows && doc?.label) doc.label = doc.label.toUpperCase();
                return doc;
            };
            const cursor = rows.find({}, { sort: { _id: 1 }, limit: 1, fields: { label: 1 } });
            handle = await cursor.observeChanges({ added(id, fields) { added.set(id, fields); } });
            await rows.removeAsync('a', { optimistic: true });
            assert.deepEqual(added.get('b'), { label: 'TWO' });
        } finally {
            prototype.findOneAsync = findOne;
            if (handle) await handle.stop();
        }
    });

    it('advances a combined skip/limit window when a skipped row leaves the selector', async function () {
        for (const [rank, _id] of ['a', 'b', 'c'].entries()) {
            await rows.insertAsync({ _id, rank, active: true }, { pushToRedis: false });
        }
        const cursor = rows.find({ active: true }, { sort: { rank: 1 }, skip: 1, limit: 1 });
        const visible = new Set();
        const handle = await cursor.observeChanges({
            added(id) { visible.add(id); }, removed(id) { visible.delete(id); },
        });
        try {
            assert.deepEqual([...visible], ['b']);
            await rows.updateAsync('a', { $set: { active: false } }, { optimistic: true });
            assert.deepEqual([...visible], ['c']);
            assert.deepEqual([...visible], (await cursor.fetchAsync()).map(row => row._id));
        } finally {
            await handle.stop();
        }
    });

    it('reconciles a top row after a rename, an external update with unknown fields, and a replacement', async function () {
        const seed = { pushToRedis: false };
        await rows.insertAsync({ _id: 'a', rank: 3, nextRank: 1 }, seed);
        await rows.insertAsync({ _id: 'b', rank: 2 }, seed);
        const cursor = rows.find({}, { sort: { rank: -1 }, limit: 1 });
        const visible = new Set();
        let notifyAdd, notifyChange;
        const handle = await cursor.observeChanges({
            added(id) { visible.add(id); notifyAdd?.(id); },
            changed(id, fields) { notifyChange?.(fields); },
            removed(id) { visible.delete(id); },
        });
        try {
            assert.deepEqual([...visible], ['a']);
            await rows.updateAsync('a', { $rename: { nextRank: 'rank' } }, { optimistic: true });
            assert.deepEqual([...visible], ['b']);

            await rows.rawCollection().updateOne({ _id: 'b' }, { $set: { rank: 0 } });
            const added = new Promise(resolve => { notifyAdd = resolve; });
            await Config.pubSubManager.publish(rows._name, { e: 'u', d: { _id: 'b' }, f: [] });
            assert.equal(await added, 'a');
            assert.deepEqual([...visible], ['a']);

            await rows.rawCollection().updateOne({ _id: 'a' }, { $set: { label: 'retained' } });
            const changed = new Promise(resolve => { notifyChange = resolve; });
            await Config.pubSubManager.publish(rows._name, { e: 'u', d: { _id: 'a' } });
            assert.deepEqual(await changed, { label: 'retained' });

            await rows.updateAsync('a', { label: 'unranked' }, { optimistic: true });
            assert.deepEqual([...visible], ['b']);
            assert.deepEqual([...visible], (await cursor.fetchAsync()).map(row => row._id));
        } finally {
            await handle.stop();
        }
    });

    it('lets recovery finish while an optimistic write awaits its retained-row callback', async function () {
        this.timeout(10000);
        await rows.insertAsync({ _id: 'held', rank: 1 }, { pushToRedis: false });
        let enter, release;
        const entered = new Promise(resolve => { enter = resolve; });
        const held = new Promise(resolve => { release = resolve; });
        const handle = await rows.find({}, { sort: { rank: 1 }, limit: 1 }).observeChanges({
            async changed() { enter(); await held; },
        });
        let returned = false, watchdog;
        try {
            const update = rows.updateAsync('held', { $set: { note: 'new' } }, { optimistic: true })
                .then(() => { returned = true; });
            await entered;
            // The callback can await application work. Recovery only needs the store update.
            let timedOut = false;
            watchdog = setTimeout(() => { timedOut = true; release(); }, 5000);
            await subscriptionManager.reloadSubscribers();
            assert.isFalse(timedOut, 'recovery waited for application callback');
            const returnedWhileHeld = returned;
            release();
            await update;
            assert.isFalse(returnedWhileHeld);
        } finally {
            clearTimeout(watchdog);
            release();
            await handle.stop();
        }
    });

    it('observes a range of IDs through the collection channel', async function () {
        const ids = [];
        const handle = await rows.find({ _id: { $gt: 'b' } }).observeChanges({ added(id) { ids.push(id); } });
        try {
            for (const _id of ['a', 'c']) await rows.insertAsync({ _id }, { optimistic: true });
            assert.deepEqual(ids, ['c']);
        } finally {
            await handle.stop();
        }
    });

    if (LocalCollection._createCollator) {
        for (const sorted of [false, true]) {
            it('delegates a locale-aware selector ' + (sorted ? 'with' : 'without') + ' a sort', async function () {
                await rows.insertAsync({ _id: 'one', label: 'Apple' }, { pushToRedis: false });
                const options = { collation: { locale: 'en', strength: 2 } };
                if (sorted) options.sort = { label: 1 };
                const cursor = rows.find({ label: 'apple' }, options);
                const visible = new Set();
                let changed;
                const update = new Promise(resolve => { changed = resolve; });
                const handle = await cursor.observeChanges({
                    added(id) { visible.add(id); }, removed(id) { visible.delete(id); },
                    changed(id) { changed(id); },
                });
                try {
                    assert.equal(handle._multiplexer._observeDriver.constructor.name, 'PollingObserveDriver');
                    assert.deepEqual([...visible], ['one']);
                    await rows.updateAsync('one', { $set: { note: 'updated' } });
                    assert.equal(await update, 'one');
                    assert.deepEqual([...visible], (await cursor.fetchAsync()).map(row => row._id));
                } finally {
                    await handle.stop();
                }
            });
        }
    }
});
