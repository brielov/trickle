// Known answers for the reference parser, so the oracle is itself checked.
// The first cases are the examples from WHATWG HTML §9.2.6.

import { expect, test } from "bun:test";
import { parse } from "./spec.ts";

const run = (s: string) => parse(new TextEncoder().encode(s));
const message = (data: string, lastEventId = "") => ({ type: "message", data, lastEventId });

test("spec example: stock ticker, three lines of data", () => {
  expect(run("data: YHOO\ndata: +2\ndata: 10\n\n").events).toEqual([message("YHOO\n+2\n10")]);
});

test("spec example: comments, ids that persist, and an empty id", () => {
  const s =
    ": test stream\n\ndata: first event\nid: 1\n\ndata:second event\nid\n\ndata:  third event\n\n";
  expect(run(s).events).toEqual([
    message("first event", "1"),
    message("second event"),
    message(" third event"),
  ]);
});

test("spec example: empty data and missing trailing blank line", () => {
  expect(run("data\n\ndata\ndata\n\ndata:").events).toEqual([message(""), message("\n")]);
});

test("spec example: one leading space is removed, no more", () => {
  expect(run("data:test\n\ndata: test\n\n").events).toEqual([message("test"), message("test")]);
});

test("CR, LF and CRLF all end lines", () => {
  expect(run("data: a\rdata: b\r\ndata: c\n\r\n").events).toEqual([message("a\nb\nc")]);
});

test("a leading BOM is stripped once", () => {
  const bom = new Uint8Array([0xef, 0xbb, 0xbf]);
  const body = new TextEncoder().encode("data: x\n\n");
  expect(parse(new Uint8Array([...bom, ...body])).events).toEqual([message("x")]);
  expect(parse(new Uint8Array([...bom, ...bom, ...body])).events).toEqual([]);
});

test("event sets the type; an empty event field falls back to message", () => {
  expect(run("event: tick\ndata: 1\n\nevent:\ndata: 2\n\n").events).toEqual([
    { type: "tick", data: "1", lastEventId: "" },
    message("2"),
  ]);
});

test("an event with no data is not dispatched and drops its type", () => {
  expect(run("event: tick\n\ndata: x\n\n").events).toEqual([message("x")]);
});

test("the last event id carries over to later events", () => {
  expect(run("id: 7\ndata: a\n\ndata: b\n\n").events).toEqual([
    message("a", "7"),
    message("b", "7"),
  ]);
});

test("an id containing NUL is ignored", () => {
  expect(run("id: a\0b\ndata: x\n\n").events).toEqual([message("x")]);
});

// An empty retry value is read as "not digits", as browsers do; the encoder
// never writes one.
test("retry takes ASCII digits only", () => {
  expect(run("retry: 1500\nretry: 7\n\n").retries).toEqual([1500, 7]);
  expect(run("retry: 1e3\nretry: -1\nretry:\nretry: 1 \n\n").retries).toEqual([]);
});

test("field names are case-sensitive and unknown fields are ignored", () => {
  expect(run("Data: x\nfoo: y\ndata: z\n\n").events).toEqual([message("z")]);
});

test("a field with no colon has an empty value", () => {
  expect(run("data\ndata: x\n\n").events).toEqual([message("\nx")]);
});

test("an incomplete final event is discarded", () => {
  expect(run("data: x\n").events).toEqual([]);
});
