import { Meteor } from "meteor/meteor";

export default async function checkValidators({ deny, allow }, evaluate) {
  for (const validator of deny) {
    if (await evaluate(validator)) throw new Meteor.Error(403, "Access denied");
  }
  for (const validator of allow) {
    if (await evaluate(validator)) return;
  }
  throw new Meteor.Error(403, "Access denied");
}
