import { Strategy } from "../constants";
import extractIdsFromSelector from "../utils/extractIdsFromSelector";

/**
 * @param selector
 * @param options
 * @returns {*}
 */
export default function getStrategy(selector = {}, options = {}) {
  if (options.limit && !options.sort) {
    options.sort = { _id: 1 };
    // throw new Meteor.Error(`Sorry, but you are not allowed to use "limit" without "sort" option.`);
  }

  if (options.limit && options.sort) {
    return Strategy.LIMIT_SORT;
  }

  if (extractIdsFromSelector(selector)) {
    return Strategy.DEDICATED_CHANNELS;
  }

  return Strategy.DEFAULT;
}
