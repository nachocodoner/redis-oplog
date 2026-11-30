/* eslint no-param-reassign: 0 no-underscore-dangle: 0 */
import checkValidators from "./checkValidators";
import { _ } from "meteor/underscore";
import transformDoc from "./transformDoc";

export default async function validatedRemove(userId, selector) {
  const findOptions = { transform: null };
  if (!this._validators.fetchAllFields) {
    findOptions.fields = {};
    findOptions.projection = {};
    _.each(this._validators.fetch, (fieldName) => {
      findOptions.fields[fieldName] = 1;
      findOptions.projection[fieldName] = 1;
    });
  }

  const doc = await this._collection.findOneAsync(selector, findOptions);
  if (!doc) {
    return 0;
  }

  await checkValidators(this._validators.remove, (validator) =>
    validator(userId, transformDoc(validator, doc))
  );

  // Back when we supported arbitrary client-provided selectors, we actually
  // rewrote the selector to {_id: {$in: [ids that we found]}} before passing to
  // Mongo to avoid races, but since selector is guaranteed to already just be
  // an ID, we don't have to any more.
  return this.removeAsync(selector, { optimistic: true });
}
