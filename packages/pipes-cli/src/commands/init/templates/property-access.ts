const identifier = /^[A-Za-z_$][\w$]*$/

/** `name` as a key of an object literal in generated code */
export function propertyKey(name: string): string {
  return identifier.test(name) ? name : JSON.stringify(name)
}

/** `name` as a property access in generated code, for example `.amount` or `["min-out"]` */
export function propertyAccess(name: string): string {
  return identifier.test(name) ? `.${name}` : `[${JSON.stringify(name)}]`
}
