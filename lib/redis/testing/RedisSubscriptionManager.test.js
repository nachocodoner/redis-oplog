import { assert } from 'chai';
import Config from '../../config';
import { MongoIDMap } from '../../cache/mongoIdMap';
import { RedisSubscriptionManager } from '../RedisSubscriptionManager';

function recoveryFixture(options) {
    const manager = new RedisSubscriptionManager();
    manager.init(options);

    let entered, release, fail;
    const reading = new Promise(resolve => { entered = resolve; });
    const snapshot = new Promise((resolve, reject) => { release = resolve; fail = reject; });
    const store = new MongoIDMap();
    const row = { _id: 'row', value: 1 };
    store.set(row._id, row);
    let reads = 0;
    const subscriber = {
        channels: ['items', 'alias'],
        observableCollection: {
            store,
            cursor: { fetchAsync() { reads++; entered(); return snapshot; } },
            add(doc) { store.set(doc._id, doc); },
            change(doc) { store.set(doc._id, doc); },
        },
        process(event, doc) {
            assert.equal(event, 'r');
            store.remove(doc._id);
        },
    };
    for (const channel of subscriber.channels) manager.store[channel] = [subscriber];
    return { manager, store, reading, release: () => release([row]), fail, reads: () => reads };
}

const removal = { e: 'r', d: { _id: 'row' } };

describe('Redis observer startup', function () {
    it('buffers only the starting observer and delivers overlapping synthetic and optimistic events in order', async function () {
        const manager = new RedisSubscriptionManager();
        manager.init();
        function observer(events) {
            return {
                channels: ['items'],
                observableCollection: { collection: {} },
                processSynthetic(event, doc, modifier) { events.push(modifier.$inc.value); },
                process(event) { events.push(event); },
            };
        }
        const existingEvents = [], startingEvents = [];
        const starting = observer(startingEvents);
        manager.starting.set(starting, []);
        manager.store.items = [observer(existingEvents), starting];
        const synthetic = { e: 'u', s: true, d: { _id: 'row' }, m: { $inc: { value: 2 } } };
        await manager.process('items', synthetic, true);
        await manager.process('items', removal);
        assert.deepEqual(existingEvents, [2, 'r']);
        assert.deepEqual(startingEvents, []);
        const handoff = manager.finishInitialization(starting);
        const later = manager.process('items', synthetic, true);
        await Promise.all([handoff, later]);
        assert.deepEqual(startingEvents, [2, 'r', 2]);
        assert.deepEqual(existingEvents, startingEvents);
    });
});

describe('Redis listener recovery', function () {
    for (const concurrent of [false, true]) {
        it('delivers an independent notification ' + (concurrent ? 'during opt-in recovery' : 'after recovery by default'), async function () {
            const fixture = recoveryFixture(concurrent ? { concurrentObserverRecovery: true } : undefined);
            const { manager } = fixture;
            const events = [];
            manager.store.other = [{
                channels: ['other'], observableCollection: { collection: {} },
                process() { events.push('other'); },
            }];
            const recovery = manager.recover(manager.store.items[0]);
            await fixture.reading;
            const delivery = manager.process('other', removal, true);
            try {
                if (concurrent) await delivery;
                else await new Promise(resolve => setImmediate(resolve));
                assert.deepEqual(events, concurrent ? ['other'] : []);
            } finally {
                fixture.release();
                await Promise.all([delivery, recovery]);
            }
            assert.deepEqual(events, ['other']);
        });
    }

    it('applies the snapshot once for a multi-channel observer before its queued removal', async function () {
        const fixture = recoveryFixture();
        const { manager } = fixture;
        const recovery = manager.reloadSubscribers();
        await fixture.reading;
        const delivery = manager.process('alias', removal, true);
        // Give the ordered queue a turn while Mongo still holds the old snapshot.
        await new Promise(resolve => setImmediate(resolve));
        fixture.release();
        await Promise.all([recovery, delivery]);
        assert.equal(fixture.reads(), 1);
        assert.isFalse(fixture.store.has('row'));
    });

    for (const fromRedis of [false, true]) {
        it('orders a recovery snapshot after an in-flight ' + (fromRedis ? 'Redis' : 'optimistic') + ' read', async function () {
            const manager = new RedisSubscriptionManager();
            manager.init();
            let entered, release;
            const reading = new Promise(resolve => { entered = resolve; });
            const held = new Promise(resolve => { release = resolve; });
            const store = new MongoIDMap();
            const row = { _id: 'row', value: 0 };
            store.set('row', row);
            const values = [];
            function change(doc) { store.set(doc._id, doc); values.push(doc.value); }
            manager.store.items = [{
                channels: ['items'],
                getFieldsOfInterest: () => true,
                observableCollection: {
                    store, change,
                    collection: { async findOneAsync() { entered(); await held; return { ...row, value: 1 }; } },
                    cursor: { fetchAsync: async () => [{ ...row, value: 2 }] },
                },
                process(event, doc) { change(doc); },
            }];
            const delivery = manager.process('items', { e: 'u', d: { _id: 'row' }, f: ['value'] }, fromRedis);
            await reading;
            const recovery = manager.reloadSubscribers();
            try {
                await new Promise(resolve => setImmediate(resolve));
                assert.deepEqual(values, []);
            } finally {
                release();
            }
            await Promise.all([delivery, recovery]);
            assert.deepEqual(values, [1, 2]);
        });
    }

    it('allows a nested optimistic write during an ordinary notification lookup', async function () {
        const manager = new RedisSubscriptionManager();
        manager.init();
        const events = [];
        manager.store.items = [{
            channels: ['items'],
            getFieldsOfInterest: () => true,
            observableCollection: {
                collection: { async findOneAsync() {
                    // A collection hook can await a local write on the same observer.
                    await manager.process('items', removal);
                    return undefined;
                } },
            },
            process(event) { events.push(event); },
        }];
        await manager.process('items', { e: 'u', d: { _id: 'row' } }, true);
        assert.deepEqual(events, ['r']);
    });

    it('releases an optimistic delivery between a failed recovery read and its retry', async function () {
        const fixture = recoveryFixture();
        const { manager } = fixture;
        const subscriber = manager.store.items[0];
        const retryInterval = Config.retryIntervalMs;
        Config.retryIntervalMs = 1;
        try {
            const recovery = manager.reloadSubscribers();
            await fixture.reading;
            const delivery = manager.process('alias', removal);
            assert.isTrue(fixture.store.has('row'));
            let presentAtRetry;
            subscriber.observableCollection.cursor.fetchAsync = async () => {
                presentAtRetry = fixture.store.has('row');
                return [];
            };
            fixture.fail(new Error('one recovery read failed'));
            await Promise.all([recovery, delivery]);
            assert.isFalse(presentAtRetry);
            assert.isFalse(fixture.store.has('row'));
        } finally {
            Config.retryIntervalMs = retryInterval;
        }
    });

    it('limits concurrent reconnect reads and skips a detached observer waiting for a slot', async function () {
        const manager = new RedisSubscriptionManager();
        manager.init({ concurrentObserverRecovery: true });
        let release;
        const gate = new Promise(resolve => { release = resolve; });
        const reads = [];
        const subscribers = Array.from({ length: 12 }, (_, index) => ({
            channels: ['items'],
            observableCollection: {
                store: new MongoIDMap(),
                cursor: { async fetchAsync() { reads.push(index); await gate; return []; } },
            },
        }));
        manager.store.items = subscribers.slice();
        const recovery = manager.reloadSubscribers();
        try {
            await new Promise(resolve => setImmediate(resolve));
            assert.isAbove(reads.length, 1);
            assert.isBelow(reads.length, subscribers.length);
            const waiting = subscribers.find((subscriber, index) => !reads.includes(index));
            manager.detach(waiting);
            release();
            await recovery;
            assert.notInclude(reads, subscribers.indexOf(waiting));
            assert.lengthOf(reads, subscribers.length - 1);
        } finally {
            release();
            await recovery;
        }
    });

    it('skips an observer detached before its queued reload starts', async function () {
        const fixture = recoveryFixture();
        const { manager } = fixture;
        const subscriber = manager.store.items[0];
        const recovery = manager.reloadSubscribers();
        // Leave another handler on each channel so detaching only removes this observer.
        for (const channel of subscriber.channels) manager.store[channel].push({});
        manager.detach(subscriber);
        fixture.release();
        await recovery;
        assert.equal(fixture.reads(), 0);
    });
});
