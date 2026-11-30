import checkValidators from "./checkValidators";
import docToValidate from "./docToValidate";

export default async function validatedInsert(userId, doc, generatedId) {
  await checkValidators(this._validators.insert, (validator) =>
    validator(userId, docToValidate(validator, doc, generatedId))
  );

  // If we generated an ID above, insert it now: after the validation, but
  // before actually inserting.
  if (generatedId !== null) doc._id = generatedId;

  await this.insertAsync(doc, { optimistic: true });
}
