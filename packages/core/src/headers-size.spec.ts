import { createRequire } from "node:module";
import { dirname, join } from "node:path";

import { describe, expect, it } from "vitest";

import { encodedHeadersSize } from "./headers-size.js";

// amqplib's own encoder, loaded by path: its `exports` map hides `lib/`.
const require = createRequire(import.meta.url);
const codec = require(join(dirname(require.resolve("amqplib")), "lib/codec.js")) as {
  encodeTable: (buffer: Buffer, table: object, offset: number) => number;
};
const amqplibSize = (table: object): number => codec.encodeTable(Buffer.alloc(65_536), table, 0);

/** A table nested `depth` levels deep, built without recursion. */
function nested(depth: number): object {
  let table: Record<string, unknown> = {};
  for (let level = 0; level < depth; level++) table = { n: table };
  return table;
}

const samples: Record<string, object> = {
  empty: {},
  strings: { ascii: "abc", accents: "é€", emoji: "😀", empty: "" },
  integers: { a: 0, b: -0, c: 127, d: -128, e: 128, f: -129, g: 32_767, h: 32_768 },
  "wide integers": { a: 2 ** 31 - 1, b: 2 ** 31, c: -(2 ** 31), d: 2 ** 53, e: 2 ** 62 },
  floats: { a: 1.5, b: Number.NaN, c: Number.POSITIVE_INFINITY, d: 2 ** 64 },
  "booleans and null": { yes: true, no: false, nothing: null },
  "undefined is skipped": { kept: 1, skipped: undefined },
  buffer: { data: Buffer.from("abcdef") },
  // Not a Buffer: amqplib encodes it as a table keyed "0", "1", …
  "typed array": { data: new Uint8Array(300) },
  arrays: { list: ["a", 1, true, null, [1, 2], { k: "v" }] },
  "nested tables": { outer: { inner: { leaf: "x" } }, other: {} },
  "explicit types": {
    a: { "!": "double", value: 1 },
    b: { "!": "byte", value: 1 },
    c: { "!": "timestamp", value: 1_700_000_000 },
    d: { "!": "decimal", value: { places: 2, digits: 1234 } },
    e: { "!": "float", value: 1.5 },
    f: { "!": "unsignedshort", value: 7 },
    g: { "!": "long", value: 1 },
    h: { "!": "table", value: { k: "v" } },
  },
  "many explicit doubles": {
    flags: Array.from({ length: 3_000 }, () => ({ "!": "double", value: 1 })),
  },
  "many booleans": { flags: Array(8_000).fill(true) },
  // amqplib walks a table with for…in: inherited enumerable keys are encoded.
  inherited: { nested: Object.create({ fromPrototype: "abc" }) as object },
  // amqplib's encoder is a loop, not recursion: depth alone is no reason to refuse.
  "5,000 levels deep": nested(5_000),
};

describe("encodedHeadersSize", () => {
  it.for(Object.entries(samples))(
    "INVARIANT: matches amqplib's encoder byte for byte — %s",
    ([, table]) => {
      expect(encodedHeadersSize(table)).toBe(amqplibSize(table));
    },
  );

  it("measures a table amqplib refuses for its size", () => {
    const table = { big: "a".repeat(70_000) };

    expect(() => amqplibSize(table)).toThrow(RangeError);
    expect(encodedHeadersSize(table)).toBe(4 + 1 + 3 + 5 + 70_000);
  });
});
