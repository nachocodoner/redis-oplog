import { EJSON } from "meteor/ejson";
import { Events } from "../../constants";
import { MongoIDMap } from "../../cache/mongoIdMap";

// The public prototype may already have been wrapped when this package loads.
let standardReads;
try {
  const { SyncMethods } = require("meteor/mongo/collection/methods_sync");
  const { AsyncMethods } = require("meteor/mongo/collection/methods_async");
  standardReads = { find: SyncMethods.find, findOneAsync: AsyncMethods.findOneAsync };
} catch {
  // Older mongo packages only expose the mutable prototype. Use per-ID refills.
}

function canReadWindowRows(collection, limit, projection) {
  if (!(limit > 0 && limit <= 2) || !projection || collection._transform) return false;
  // A refill normally calls findOneAsync. A custom read or a collection hook
  // can change which row or fields the publication receives.
  if (!standardReads || collection.find !== standardReads.find ||
      collection.findOneAsync !== standardReads.findOneAsync) return false;
  for (const method of ["find", "findOne"]) {
    const hooks = collection._hooks?.[method];
    if (hooks?.before?.length || hooks?.after?.length) return false;
  }
  const fields = Object.values(projection);
  return fields.length > 0 && fields.every(value => value === 1 || value === true);
}

/**
 * @param observableCollection
 * @param newCommer
 * @param event
 * @param modifiedFields
 */
export default async function (
  observableCollection,
  newCommer,
  event,
  modifiedFields
) {
  const { store, selector, options, collection } = observableCollection;
  const { fields, projection, ...windowOptions } = options;

  const newStore = new MongoIDMap();
  const requested = projection || fields;
  // For a one- or two-row inclusion projection, fetch the refill in the
  // membership query. Keep large result sets and transformed reads ID-only.
  const includeRows = canReadWindowRows(collection, options.limit, requested);
  const windowRows = await collection
    .find(selector, { ...windowOptions, fields: includeRows ? requested : { _id: 1 }, transform: null })
    .fetchAsync();

  windowRows.forEach((doc) => newStore.set(doc._id, doc));

  let added = false;
  await store.compareWith(newStore, {
    async leftOnly(docId) {
      await observableCollection.remove(docId);
    },
    async rightOnly(docId, row) {
      if (newCommer && EJSON.equals(docId, newCommer._id)) {
        added = true;
        await observableCollection.add(newCommer);
      } else if (includeRows) {
        await observableCollection.add(row, true);
      } else {
        await observableCollection.addById(docId);
      }
    },
  });

  // if we have an update, and we have a newcommer, that new commer may be inside the ids
  // TODO: maybe refactor this in a separate action (?)
  if (
    newCommer &&
    Events.UPDATE === event &&
    !added &&
    store.has(newCommer._id)
  ) {
    await observableCollection.change(newCommer, modifiedFields);
  }
}
