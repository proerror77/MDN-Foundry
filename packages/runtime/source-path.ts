export function resolveSourcePath(row: Record<string, unknown>, path: string): unknown {
  return path.split('.').reduce<unknown>((value, key) => {
    if (!value || typeof value !== 'object') return undefined;
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') return undefined;
    return Object.hasOwn(value, key) ? Reflect.get(value, key) : undefined;
  }, row);
}
