/**
 * The scalar types amqplib encodes when a value names its own —
 * `{ "!": "timestamp", value }` — with the bytes each takes, type byte included.
 */
const EXPLICIT_SIZES = new Map<unknown, number>([
  ["double", 9],
  ["float64", 9],
  ["long", 9],
  ["int64", 9],
  ["timestamp", 9],
  ["decimal", 6],
  ["int", 5],
  ["int32", 5],
  ["unsignedint", 5],
  ["uint32", 5],
  ["float", 5],
  ["short", 3],
  ["int16", 3],
  ["unsignedshort", 3],
  ["uint16", 3],
  ["byte", 2],
  ["int8", 2],
  ["unsignedbyte", 2],
  ["uint8", 2],
]);

/** amqplib picks the narrowest signed integer; anything else is 8 bytes. */
function numberSize(value: number): number {
  if (!Number.isInteger(value)) return 9;
  if (value >= -0x80 && value < 0x80) return 2;
  if (value >= -0x8000 && value < 0x8000) return 3;
  return value >= -0x80000000 && value < 0x80000000 ? 5 : 9;
}

/**
 * The bytes one value takes, type byte included. A table or an array counts
 * its type byte here and is pushed on `containers` to be measured in turn.
 */
function valueSize(value: unknown, containers: unknown[]): number {
  const typed = typeof value === "object" && value !== null && Object.hasOwn(value, "!");
  const type: unknown = typed ? (value as Record<string, unknown>)["!"] : typeof value;
  const val: unknown = typed ? (value as Record<string, unknown>)["value"] : value;
  if (type === "table" || (type === "object" && val !== null && !Buffer.isBuffer(val))) {
    containers.push(val);
    return 1;
  }
  if (type === "string") return 5 + Buffer.byteLength(String(val));
  if (type === "boolean") return 2;
  if (type === "object") return Buffer.isBuffer(val) ? 5 + val.length : 1;
  if (type === "number") return typeof val === "number" ? numberSize(val) : 9;
  // A type amqplib cannot encode (a bigint, say) is its error to raise.
  return EXPLICIT_SIZES.get(type) ?? 9;
}

/**
 * The size, in bytes, of `headers` as an AMQP field table — the number
 * amqplib's `encodeTable` (`lib/codec.js`) returns, which it checks against a
 * 64 KiB buffer and throws past. Kept equal to it by `headers-size.spec.ts`,
 * which runs both on the same tables.
 *
 * A loop over an explicit stack, as amqplib's encoder is: how deep a table
 * nests is the sender's to choose, and must not be able to overflow this one.
 *
 * @internal
 */
export function encodedHeadersSize(headers: object): number {
  let size = 0;
  const containers: unknown[] = [headers];
  while (containers.length > 0) {
    const container = containers.pop();
    size += 4; // the length prefix
    if (Array.isArray(container)) {
      for (const item of container) size += valueSize(item, containers);
      continue;
    }
    // for…in, not Object.entries: amqplib encodes inherited enumerable keys
    // too (the table it builds for a publish inherits the caller's headers).
    // oxlint-disable-next-line guard-for-in -- see above
    for (const key in container as object) {
      const item = (container as Record<string, unknown>)[key];
      if (item !== undefined) size += 1 + Buffer.byteLength(key) + valueSize(item, containers);
    }
  }
  return size;
}
