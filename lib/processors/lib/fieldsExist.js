export function hasSortFields(sort, modifiedFields) {
  // External producers and document replacements may have no complete field list.
  if (!modifiedFields?.length) return true;
  const paths = Array.isArray(sort)
    ? sort.map(part => Array.isArray(part) ? part[0] : part)
    : Object.keys(sort);
  return paths.some(path => modifiedFields.some(field =>
    field === path || field.startsWith(path + ".") || path.startsWith(field + ".")
  ));
}
