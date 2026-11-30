import { assert } from 'chai';
import run from '../getFields';

describe('Unit # getFields', function () {
    it('Should work', function () {
        let fields = run({
            $set: {
                a: {
                    d: 1
                },
                'profile.test': 1
            },
            $inc: {
                b: 1
            }
        }).fields;

        assert.lengthOf(fields, 3);
        assert.include(fields, 'a');
        assert.include(fields, 'b');
        assert.include(fields, 'profile.test');

        // A replacement's omitted fields are unknown to the publisher.
        assert.deepEqual(run({ a: 1 }), { fields: ['a'], topLevelFields: [], replacement: true });
    });

    it('includes both rename paths and collapses positional array changes', function () {
        const result = run({ $rename: { 'old.rank': 'new.rank' }, $set: { 'rows.$[entry].value': 1 } });
        assert.deepEqual(result.fields, ['old.rank', 'new.rank', 'rows']);
        assert.deepEqual(result.topLevelFields, ['old', 'new', 'rows']);
    });
});
