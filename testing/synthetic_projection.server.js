import { assert } from 'chai';
import { Mongo } from 'meteor/mongo';
import { SyntheticMutator } from 'meteor/cultofcoders:redis-oplog';

describe('Projected synthetic observer', function () {
    const rows = new Mongo.Collection('synthetic_projection_contract');
    it('projects both added and changed fields while retaining private modifier state', async function () {
        const events = [];
        let finished;
        const removed = new Promise(resolve => { finished = resolve; });
        const handle = await rows.find({}, { fields: { label: 1 } }).observeChanges({
            added(id, fields) { events.push(['added', id, fields]); },
            changed(id, fields) { events.push(['changed', id, fields]); },
            removed(id) { events.push(['removed', id]); finished(); },
        });
        try {
            await SyntheticMutator.insert(rows._name, { _id: 'row', label: 'initial', internal: 1 });
            await SyntheticMutator.update(rows._name, 'row', { $set: { internal: 2 } });
            await SyntheticMutator.update(rows._name, 'row', { $rename: { internal: 'label' } });
            await SyntheticMutator.remove(rows._name, 'row');
            await removed;
            assert.deepEqual(events, [
                ['added', 'row', { label: 'initial' }],
                ['changed', 'row', { label: 2 }],
                ['removed', 'row'],
            ]);
            assert.isUndefined(await rows.findOneAsync('row'));
        } finally {
            await handle.stop();
        }
    });
});
