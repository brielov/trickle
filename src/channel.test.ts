// Channels in process: fan-out, ids, replay, the credit, membership, onEmpty
// and errors. Scenarios with real servers and clients are in scenario.test.ts.

import { expect, test } from "bun:test";
import { type Channel, createChannel } from "./channel.ts";
import { parse } from "./spec.ts";
import type { ServerLike } from "./stream.ts";

const inert: ServerLike = { timeout() {} };

function connect(channel: Channel, lastEventId?: string, signal?: AbortSignal) {
  const headers: Record<string, string> =
    lastEventId === undefined ? {} : { "Last-Event-ID": lastEventId };
  return channel.connect(new Request("http://x/", { headers, signal }), inert);
}

/** Event names a client received, once its stream has ended. */
async function names(response: Response) {
  const { events } = parse(new Uint8Array(await response.arrayBuffer()));
  return events.map((e) => e.type);
}

/** Sends e0 … e(n-1); returns the channel's epoch, read by a client that saw e0 and left. */
async function history(channel: Channel, n: number, data: unknown = "x") {
  const probe = connect(channel).body!.getReader();
  channel.send("e0", data);
  await probe.read(); // the opener
  const id = parse((await probe.read()).value!).events[0]!.lastEventId;
  await probe.cancel();
  for (let i = 1; i < n; i++) channel.send(`e${i}`, data);
  return id.slice(0, 8);
}

test("one encoded frame is shared by every client, with ids epoch-seq", async () => {
  const channel = createChannel({ heartbeat: 0 });
  const a = connect(channel).body!.getReader();
  const b = connect(channel).body!.getReader();
  channel.send("tick", 1);
  channel.send("tick", 2);
  await a.read();
  await b.read(); // the openers
  const [a0, b0] = [(await a.read()).value!, (await b.read()).value!];
  expect(a0).toBe(b0); // the same Uint8Array, not a copy
  const id = parse(a0).events[0]!.lastEventId;
  expect(id).toMatch(/^[0-9a-z]{8}-0$/);
  expect(parse((await a.read()).value!).events[0]!.lastEventId).toBe(`${id.slice(0, 8)}-1`);
  channel.close();
});

test("every channel's epoch is 8 base-36 characters, and they differ", async () => {
  const epochs = new Set<string>();
  for (let i = 0; i < 1_000; i++) {
    const channel = createChannel({ heartbeat: 0 });
    const epoch = await history(channel, 1);
    expect(epoch).toMatch(/^[0-9a-z]{8}$/);
    epochs.add(epoch);
    channel.close();
  }
  expect(epochs.size).toBe(1_000);
});

test("a reconnecting client gets exactly what it missed, by the replay rules", async () => {
  const channel = createChannel({ heartbeat: 0, replay: 3 });
  const epoch = await history(channel, 5); // seqs 0–4; the ring holds e2, e3, e4
  const other = epoch === "zzzzzzzz" ? "yyyyyyyy" : "zzzzzzzz";
  const cases: [string | undefined, string[]][] = [
    [`${epoch}-2`, ["e3", "e4"]],
    [`${epoch}-0`, ["e2", "e3", "e4"]], // older than the ring: what it holds, nothing earlier
    [`${epoch}-4`, []],
    [`${epoch}-99`, []],
    [`${other}-1`, ["e2", "e3", "e4"]], // another channel's id: it has seen none of these
    ["abc", []],
    [`${epoch.toUpperCase()}-1`, []],
    [`${epoch}-01`, []],
    [undefined, []],
  ];
  const responses = cases.map(([id]) => connect(channel, id));
  // Only the header counts: a lastEventId query parameter is the app's business.
  const query = new Request(`http://x/?lastEventId=${epoch}-2`);
  cases.push(["?lastEventId", []]);
  responses.push(channel.connect(query, inert));
  channel.close();
  for (const [i, [id, expected]] of cases.entries()) {
    expect([id, await names(responses[i]!)]).toEqual([id, expected]);
  }
});

test("replay 0 keeps nothing; any safe integer is a valid replay", async () => {
  const none = createChannel({ heartbeat: 0 });
  const epoch = await history(none, 3);
  const late = connect(none, `${epoch}-0`);
  none.close();
  expect(await names(late)).toEqual([]);

  const huge = createChannel({ heartbeat: 0, replay: Number.MAX_SAFE_INTEGER });
  await history(huge, 3);
  const fresh = connect(huge, "zzzzzzzz-0");
  huge.close();
  expect(await names(fresh)).toEqual(["e0", "e1", "e2"]);
});

test("a replay larger than maxBuffered is not cut off by live events or heartbeats", async () => {
  const maxBuffered = 1024;
  const channel = createChannel({ heartbeat: 10, maxBuffered, replay: 20 });
  await history(channel, 20, "r".repeat(600)); // ~12 KB of replay, over 10× the limit
  const response = connect(channel, "zzzzzzzz-0");
  channel.send("live", 1);
  await Bun.sleep(50); // several heartbeats while nothing is read
  expect(channel.clients).toBe(1);

  const reader = response.body!.getReader();
  let text = "";
  while (!text.includes("event: live"))
    text += new TextDecoder().decode((await reader.read()).value);
  const received = parse(new TextEncoder().encode(text)).events.map((e) => e.type);
  expect(received).toEqual([...Array.from({ length: 20 }, (_, i) => `e${i}`), "live"]);

  // Behind them, the heartbeats written while nothing was read. Reading them
  // drains the queue, so the credit is gone and the limit applies to new bytes.
  let rest = "";
  let pending = reader.read();
  while (true) {
    const next = await Promise.race([pending, Bun.sleep(5).then(() => undefined)]);
    if (next === undefined) break;
    rest += new TextDecoder().decode(next.value);
    pending = reader.read();
  }
  // An outstanding read would take the next chunk straight out of the queue.
  pending.catch(() => {});
  reader.releaseLock();
  expect(rest.length).toBeGreaterThanOrEqual(6);
  expect(rest.replaceAll(":\n\n", "")).toBe("");
  channel.send("a", "x".repeat(600));
  channel.send("b", "x".repeat(600));
  expect(channel.clients).toBe(1);
  channel.send("c", "x".repeat(600));
  expect(channel.clients).toBe(0);
});

test("a client cut off during fan-out leaves; the one after it still gets the event", async () => {
  const channel = createChannel({ heartbeat: 0, maxBuffered: 100 });
  const older = connect(channel);
  channel.send("big", "x".repeat(200)); // older now holds more than 100 bytes
  const newer = connect(channel);
  channel.send("small", 1);
  expect(channel.clients).toBe(1);
  expect(await older.text().then(String, () => "errored")).toBe("errored");
  channel.close();
  expect(await names(newer)).toEqual(["small"]);
});

test("clients counts open streams through churn and pre-aborted connects", async () => {
  const channel = createChannel({ heartbeat: 0, replay: 5 });
  const epoch = await history(channel, 2);
  const leaving = Array.from({ length: 3 }, () => new AbortController());
  const responses = leaving.map((c) => connect(channel, undefined, c.signal));
  connect(channel);
  expect(channel.clients).toBe(4);
  leaving[0]!.abort();
  await responses[1]!.body!.cancel();
  expect(channel.clients).toBe(2);
  // Already aborted, with an id that would replay: no throw, no client.
  connect(channel, `${epoch}-0`, AbortSignal.abort());
  expect(channel.clients).toBe(2);
  channel.close();
  expect(channel.clients).toBe(0);
});

test("onEmpty runs in a microtask, once per burst of leaves, only while open and empty", async () => {
  let calls = 0;
  const channel = createChannel({ heartbeat: 0, onEmpty: () => calls++ });
  const a = new AbortController();
  const b = new AbortController();
  connect(channel, undefined, a.signal);
  connect(channel, undefined, b.signal);
  a.abort();
  await Bun.sleep(0);
  expect(calls).toBe(0); // b is still connected

  b.abort();
  expect(calls).toBe(0); // not synchronously
  await Promise.resolve(); // a microtask later, not a task
  expect(calls).toBe(1);

  connect(channel, undefined, AbortSignal.abort());
  connect(channel, undefined, AbortSignal.abort());
  await Promise.resolve();
  expect(calls).toBe(2); // two pre-aborted connects in one tick: one call

  const c = new AbortController();
  connect(channel, undefined, c.signal);
  c.abort();
  channel.close();
  await Bun.sleep(0);
  expect(calls).toBe(2); // closed before the check ran
});

// Caught, it would vanish; uncaught, it reaches the process like any other error.
test("an error thrown by onEmpty is not caught", async () => {
  const script = `
    import { createChannel } from ${JSON.stringify(import.meta.dir + "/channel.ts")};
    const channel = createChannel({ heartbeat: 0, onEmpty() { throw new Error("from onEmpty"); } });
    channel.connect(new Request("http://x/", { signal: AbortSignal.abort() }), { timeout() {} });
  `;
  const child = Bun.spawn([process.execPath, "-e", script], { stderr: "pipe" });
  expect(await child.exited).not.toBe(0);
  expect(await new Response(child.stderr).text()).toContain("from onEmpty");
});

test("validation comes first; a closed channel refuses sends and answers connects with 204", () => {
  expect(() => createChannel({ replay: -1 })).toThrow(RangeError);
  expect(() => createChannel({ replay: "3" as unknown as number })).toThrow(
    "replay must be a number",
  );
  expect(() => createChannel({ onEmpty: 5 as unknown as () => void })).toThrow(TypeError);
  expect(() => createChannel({ heartbeat: 2 ** 31 })).toThrow(RangeError);
  expect(() => createChannel(null as unknown as {})).toThrow("options must be an object");

  const channel = createChannel({ heartbeat: 0 });
  expect(() => channel.send("m", 1, null as unknown as {})).toThrow("options must be an object");
  expect(() => channel.send("m", 1, { retry: -1 })).toThrow(RangeError);
  const bad = { headers: 5 as unknown as Bun.HeadersInit };
  expect(() => channel.connect(new Request("http://x/"), inert, bad)).toThrow(
    "headers must be a HeadersInit",
  );
  channel.close();
  channel.close();
  expect(() => channel.send("bad\nname", 1)).toThrow(TypeError);
  expect(() => channel.send("m", 1)).toThrow("channel is closed");
  expect(() => channel.connect(undefined as unknown as Request, inert)).toThrow(TypeError);
  expect(connect(channel).status).toBe(204);
  expect(channel.closed).toBe(true);
});

test("using closes the channel and its streams", async () => {
  let response!: Response;
  let channel!: Channel;
  {
    using c = createChannel({ heartbeat: 0 });
    channel = c;
    response = connect(c);
  }
  expect(channel.closed).toBe(true);
  expect(await response.text()).toBe(":\n\n");
});

test("typed channels check payloads at compile time", () => {
  const channel = createChannel<{ update: { count: number } }>({ heartbeat: 0 });
  channel.send("update", { count: 1 });
  // @ts-expect-error: wrong payload type
  channel.send("update", { count: "1" });
  // @ts-expect-error: unknown event
  channel.send("other", 1);
  channel.close();
});
