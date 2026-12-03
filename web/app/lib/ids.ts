// Snowflake message IDs are 64-bit values (~2.1e18) and therefore exceed
// Number.MAX_SAFE_INTEGER. They must stay decimal strings from the wire to
// rendering; converting them through Number() silently corrupts the low bits.
//
// Protobuf int64 fields decode as protobufjs Long objects over the WebSocket,
// while HTTP/protojson surfaces already send decimal strings. Callers should
// pass either form through idString() and compare with sameId().

type RawId = string | number | bigint | { toString(): string } | null | undefined;

// idString normalizes a wire ID to its exact decimal string. Missing, zero and
// non-numeric values are treated as absent so callers never render a bogus
// "0" message ID.
export function idString(value: RawId): string | undefined {
  if (value === null || value === undefined) return undefined;
  const text = (typeof value === "string" ? value.trim() : String(value)).trim();
  if (!text || text === "0" || !/^[0-9]+$/.test(text)) return undefined;
  return text;
}

// hasId reports whether a value holds a usable (non-zero) message ID.
export function hasId(value: RawId): boolean {
  return idString(value) !== undefined;
}

// sameId compares two IDs by their normalized decimal representation. A
// missing ID never matches, including another missing ID.
export function sameId(a: RawId, b: RawId): boolean {
  const left = idString(a);
  if (left === undefined) return false;
  return left === idString(b);
}
