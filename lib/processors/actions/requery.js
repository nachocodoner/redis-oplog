import { EJSON } from "meteor/ejson";
import { Mongo } from "meteor/mongo";
import { Events } from "../../constants";
import { MongoIDMap } from "../../cache/mongoIdMap";

function canReadWindowRows(collection, limit, projection) {
  if (!(limit > 0 && limit <= 2) || !projection || collection._transform) return false;
  // A refill normally calls findOneAsync. A custom read or a collection hook
  // can change which row or fields the publication receives.
  if (collection.find !== Mongo.Collection.prototype.find ||
      collection.findOneAsync !== Mongo.Collection.prototype.findOneAsync) return false;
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
