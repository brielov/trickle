// The encoder is checked three ways: byte-exact known answers, a property test
// that parses generated frames back with the spec's own algorithm (src/spec.ts),
// and a differential run of the same bytes through eventsource-parser, an
// implementation written by someone else.

import { describe, expect, test } from "bun:test";
import { createParser } from "eventsource-parser";
import { encodeComment, encodeEvent, encodeRetry, opener } from "./encode.ts";
import { parse, type SpecResult } from "./spec.ts";

const text = (bytes: Uint8Array) => new TextDecoder().decode(bytes);

describe("known answers", () => {
  test("event with every field, in field order", () => {
    expect(text(encodeEvent("tick", { n: 1 }, { id: "7", retry: 500 }))).toBe(
      'id: 7\nevent: tick\nretry: 500\ndata: {"n":1}\n\n',
    );
  });

  test("a string payload is sent as-is, one data line per line", () => {
    expect(text(encodeEvent("m", "a\r\nb\rc\nd"))).toBe(
      "event: m\ndata: a\ndata: b\ndata: c\ndata: d\n\n",
    );
  });

  test("empty and line-ending-only payloads still dispatch", () => {
    expect(text(encodeEvent("m", ""))).toBe("event: m\ndata: \n\n");
    expect(text(encodeEvent("m", "\n"))).toBe("event: m\ndata: \ndata: \n\n");
  });

  test("non-strings go through JSON.stringify", () => {
    expect(text(encodeEvent("m", null))).toBe("event: m\ndata: null\n\n");
    expect(text(encodeEvent("m", [1, "x"]))).toBe('event: m\ndata: [1,"x"]\n\n');
    expect(text(encodeEvent("m", new Date(0)))).toBe(
      'event: m\ndata: "1970-01-01T00:00:00.000Z"\n\n',
    );
  });

  test("an empty id is written, so it resets the client's last id", () => {
    expect(text(encodeEvent("m", "x", { id: "" }))).toBe("id: \nevent: m\ndata: x\n\n");
  });

  test("comments", () => {
    expect(text(encodeComment())).toBe(":\n\n");
    expect(text(encodeComment(""))).toBe(":\n\n");
    expect(text(encodeComment("hi\nthere"))).toBe(": hi\n: there\n\n");
    expect(encodeComment()).toBe(opener);
  });

  test("retry frame", () => {
    expect(text(encodeRetry(0))).toBe("retry: 0\n\n");
    expect(text(encodeRetry(3000))).toBe("retry: 3000\n\n");
  });
});

describe("validation", () => {
  test.each([[""], ["a\nb"], ["a\rb"], ["a\0b"], [7 as unknown as string]])(
    "event %p is refused",
    (event) => expect(() => encodeEvent(event, "x")).toThrow(TypeError),
  );

  test.each([["a\nb"], ["a\rb"], ["a\0b"], [1 as unknown as string]])("id %p is refused", (id) =>
    expect(() => encodeEvent("m", "x", { id })).toThrow(TypeError),
  );

  test.each([[-1], [1.5], [1e21], [Number.NaN], [Infinity]])("retry %p is refused", (retry) => {
    expect(() => encodeEvent("m", "x", { retry })).toThrow(RangeError);
    expect(() => encodeRetry(retry)).toThrow(RangeError);
  });

  test("retry of the wrong type is a TypeError", () => {
    expect(() => encodeRetry("5" as unknown as number)).toThrow(TypeError);
  });

  test("payloads JSON.stringify cannot encode", () => {
    expect(() => encodeEvent("m", undefined)).toThrow(TypeError);
    expect(() => encodeEvent("m", () => 1)).toThrow(TypeError);
    expect(() => encodeEvent("m", 1n)).toThrow(TypeError);
    const cyclic: { self?: unknown } = {};
    cyclic.self = cyclic;
    expect(() => encodeEvent("m", cyclic)).toThrow(TypeError);
  });

  test("comment of the wrong type", () => {
    expect(() => encodeComment(1 as unknown as string)).toThrow(TypeError);
  });
});

const badRetries = [-1, -1e6, 0.5, 1e21, Number.NaN, Infinity, -0.1];

// Property test. A failure prints its seed; rerun with TRICKLE_SEED=<seed>.

const cases = process.env.TRICKLE_PROPS === "long" ? 200_000 : 2_000;

// mulberry32: tiny, fast, and good enough to spread cases over the alphabet.
function rng(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Weighted towards the characters the format treats specially.
const alphabet = [
  "\r",
  "\n",
  "\r\n",
  ":",
  " ",
  "\0",
  "é",
  "😀",
  "\uD800",
  "a",
  "b",
  "z",
  "data",
  "id",
];
const lineSafe = alphabet.filter((c) => !/[\r\n\0]/.test(c));

type Rand = () => number;
const pick = <T>(r: Rand, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!;
const str = (r: Rand, chars: readonly string[], max = 8) => {
  let s = "";
  for (let n = Math.floor(r() * max); n > 0; n--) s += pick(r, chars);
  return s.toWellFormed();
};

function payload(r: Rand): unknown {
  switch (Math.floor(r() * 5)) {
    case 0:
      return { [str(r, alphabet)]: str(r, alphabet), n: Math.floor(r() * 1e6) };
    case 1:
      return [str(r, alphabet), null, r() < 0.5];
    case 2:
      return r() * 1e6;
    case 3:
      return null;
    default:
      return str(r, alphabet, 12);
  }
}

// Generates a stream of frames and the result the spec says a client sees.
function generate(r: Rand): { bytes: Uint8Array; expected: SpecResult } {
  const expected: SpecResult = { events: [], retries: [] };
  const opening = r() < 0.3 ? Math.floor(r() * 1e9) : undefined;
  const frames: Uint8Array[] = [opening === undefined ? opener : encodeRetry(opening)];
  if (opening !== undefined) expected.retries.push(opening);
  let lastEventId = "";
  for (let n = 1 + Math.floor(r() * 6); n > 0; n--) {
    if (r() < 0.2) {
      frames.push(encodeComment(str(r, alphabet)));
      continue;
    }
    const type = str(r, lineSafe, 6) || "m";
    const id = r() < 0.5 ? str(r, lineSafe) : undefined;
    const retry = r() < 0.2 ? Math.floor(r() * 1e9) : undefined;
    const data = payload(r);
    frames.push(encodeEvent(type, data, { id, retry }));

    if (id !== undefined) lastEventId = id;
    if (retry !== undefined) expected.retries.push(retry);
    const raw = typeof data === "string" ? data : JSON.stringify(data);
    expected.events.push({ type, data: raw.replace(/\r\n|\r/g, "\n"), lastEventId });
  }
  return { bytes: Buffer.concat(frames), expected };
}

// Feeds the bytes to eventsource-parser in random byte-sized chunks.
function viaEventsourceParser(r: Rand, bytes: Uint8Array): SpecResult {
  const result: SpecResult = { events: [], retries: [] };
  let lastEventId = "";
  const parser = createParser({
    onId: (id) => (lastEventId = id),
    onRetry: (ms) => result.retries.push(ms),
    onEvent: (e) => result.events.push({ type: e.event ?? "message", data: e.data, lastEventId }),
  });
  const decoder = new TextDecoder();
  for (let i = 0; i < bytes.length;) {
    const end = Math.min(bytes.length, i + 1 + Math.floor(r() * 16));
    parser.feed(decoder.decode(bytes.subarray(i, end), { stream: true }));
    i = end;
  }
  return result;
}

test(`property: ${cases} generated streams round-trip through the spec parser and eventsource-parser`, () => {
  const seed = Number(process.env.TRICKLE_SEED ?? Date.now() % 2 ** 31);
  const r = rng(seed);
  for (let i = 0; i < cases; i++) {
    const { bytes, expected } = generate(r);
    const spec = parse(bytes);
    if (!Bun.deepEquals(spec, expected)) {
      throw new Error(
        `seed ${seed}, case ${i}: spec parser disagrees with encoder input\n` +
          JSON.stringify({ expected, spec }),
      );
    }
    const other = viaEventsourceParser(r, bytes);
    if (!Bun.deepEquals(other, spec)) {
      throw new Error(
        `seed ${seed}, case ${i}: eventsource-parser disagrees with the spec parser\n` +
          JSON.stringify({ spec, other }),
      );
    }
  }
});

test(`property: ${cases} invalid inputs throw and produce nothing`, () => {
  const seed = Number(process.env.TRICKLE_SEED ?? Date.now() % 2 ** 31);
  const r = rng(seed);
  for (let i = 0; i < cases; i++) {
    const bad = str(r, lineSafe, 4) + pick(r, ["\r", "\n", "\0"]) + str(r, lineSafe, 4);
    const which = Math.floor(r() * 3);
    const attempt =
      which === 0
        ? () => encodeEvent(bad, "x")
        : which === 1
          ? () => encodeEvent("m", "x", { id: bad })
          : () => encodeEvent("m", "x", { retry: pick(r, badRetries) });
    const expected = which === 2 ? RangeError : TypeError;
    try {
      attempt();
    } catch (e) {
      if (e instanceof expected) continue;
      throw new Error(`seed ${seed}, case ${i}: wrong error ${String(e)}`);
    }
    throw new Error(`seed ${seed}, case ${i}: accepted ${JSON.stringify(bad)}`);
  }
});
