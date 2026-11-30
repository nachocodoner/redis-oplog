export default function getFields(modifier) {
  const operators = Object.keys(modifier);
  if (!operators.some(key => key.startsWith("$"))) {
    // Keep the wire hints for older readers. Omitted fields can also change.
    return { fields: operators, topLevelFields: [], replacement: true };
  }
  const fields = new Set();
  const topLevelFields = new Set();
  for (const [operator, operands] of Object.entries(modifier)) {
    const paths = Object.keys(operands);
    if (operator === "$rename") paths.push(...Object.values(operands));
    for (const path of paths) {
      // A positional or numeric array update can affect the whole parent.
      const [parent] = path.split(/\.(?:\d+(?=\.|$)|\$)/, 1);
      fields.add(parent);
      topLevelFields.add(path.split(".")[0]);
    }
  }
  return { fields: [...fields], topLevelFields: [...topLevelFields] };
}
