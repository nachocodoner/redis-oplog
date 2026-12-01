import { LocalCollection } from "meteor/minimongo";

export default function extractIdsFromSelector(selector) {
  const filter = selector?._id;
  if (LocalCollection._selectorIsId(filter)) return [filter];
  if (Array.isArray(filter?.$in) && Object.keys(filter).length === 1 &&
      filter.$in.every(LocalCollection._selectorIsId)) {
    return filter.$in;
  }
  return null;
}
