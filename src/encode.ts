// The event-stream wire format (WHATWG HTML §9.2). Each function returns one
// complete frame, ending in the blank line that dispatches it. Input is checked
// here, once, so a frame that leaves this module is always well-formed: a
// payload is split on every line ending a client recognises, and fields that
// must stay on one line are refused if they cannot.

const encoder = new TextEncoder();
const lineEnd = /\r\n|\r|\n/;
const unsafe = /[\r\n\0]/;

/**
 * The first bytes of every stream: an empty comment that flushes the headers.
 * Shared by every stream, so it must never be written to.
 */
export const opener = encoder.encode(":\n\n");

/** A value JSON.stringify can encode, for typing payloads in an event map. */
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | { toJSON(): unknown }
  | JsonValue[]
  | { [key: string]: JsonValue };

/** Optional fields of an event frame. */
export interface SendOptions {
  id?: string;
  retry?: number;
}

export function encodeEvent(event: string, data: unknown, options: SendOptions = {}): Uint8Array {
  checkObject("options", options);
  const { id, retry } = options;
  if (typeof event !== "string" || event === "" || unsafe.test(event)) {
    throw new TypeError("event must be a non-empty string without CR, LF or NUL");
  }
  if (id !== undefined && (typeof id !== "string" || unsafe.test(id))) {
    throw new TypeError("id must be a string without CR, LF or NUL");
  }
  if (retry !== undefined) checkCount("retry", retry);
  const payload = typeof data === "string" ? data : JSON.stringify(data);
  if (payload === undefined) throw new TypeError("data must be a string or JSON-serializable");

  let frame = id === undefined ? "" : `id: ${id}\n`;
  frame += `event: ${event}\n`;
  if (retry !== undefined) frame += `retry: ${retry}\n`;
  return encoder.encode(frame + prefixLines("data: ", payload) + "\n");
}

export function encodeComment(text = ""): Uint8Array {
  if (typeof text !== "string") throw new TypeError("comment must be a string");
  return text === "" ? opener : encoder.encode(prefixLines(": ", text) + "\n");
}

export function encodeRetry(ms: number): Uint8Array {
  checkCount("retry", ms);
  return encoder.encode(`retry: ${ms}\n\n`);
}

/**
 * Checks a count of milliseconds or bytes. Clients ignore a retry that is not
 * all ASCII digits, so anything String() would print otherwise (fractions,
 * exponents, signs) is refused; other counts follow the same rule.
 */
export function checkCount(name: string, n: number): void {
  if (typeof n !== "number") throw new TypeError(`${name} must be a number`);
  if (!Number.isSafeInteger(n) || n < 0) {
    throw new RangeError(`${name} must be a non-negative safe integer`);
  }
}

/** Checks that an options argument is an object, so its fields can be read. */
export function checkObject(name: string, value: unknown): void {
  if (typeof value !== "object" || value === null) throw new TypeError(`${name} must be an object`);
}

function prefixLines(prefix: string, text: string): string {
  let out = "";
  for (const line of text.split(lineEnd)) out += prefix + line + "\n";
  return out;
}
