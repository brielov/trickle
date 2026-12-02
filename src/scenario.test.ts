// The brief's scenarios 2–5, end to end: real Bun.serve, real EventSource
// clients (eventsource@5, F6), and a relay that drops connections to force
// reconnects. Scenarios that take minutes run with TRICKLE_SLOW=1.

import { afterEach, expect, test } from "bun:test";
import { EventSource, type EventSourceInit } from "eventsource";
import type { Socket } from "node:net";
import { type Channel, createChannel } from "./channel.ts";
import { parse } from "./spec.ts";
import type { ServerLike } from "./stream.ts";
import { type Listener, listeners, relay, serve, within } from "./support.ts";

const slowly = process.env.TRICKLE_SLOW === "1" ? test.concurrent : test.skip;

// For the tests that run one at a time. The slow tests run concurrently with
// them and clean up after themselves, or a fast test's cleanup would close them.
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  await Promise.all(cleanup.splice(0).map((f) => f()));
});

/** An EventSource that records every event it dispatches, and its errors. */
function listen(url: string | URL, names: string[], init?: EventSourceInit) {
  const source = new EventSource(url, init);
  const seen: { type: string; data: string; id: string }[] = [];
  let errors = 0;
  for (const name of names) {
    source.addEventListener(name, (e) =>
      seen.push({ type: name, data: e.data, id: e.lastEventId }),
    );
  }
  source.addEventListener("error", () => errors++);
  return {
    source,
    seen,
    errors: () => errors,
  };
}

test("scenario 2: every dashboard tab receives every update", async () => {
  const dashboard = createChannel<{ update: { count: number } }>({ heartbeat: 0 });
  const { server } = serve("tcp", (req, srv) => dashboard.connect(req, srv));
  cleanup.push(
    () => dashboard.close(),
    () => server.stop(true),
  );

  const tabs = [1, 2, 3].map(() => listen(server.url, ["update"]));
  cleanup.push(...tabs.map((t) => () => t.source.close()));
  expect(await within(2_000, () => dashboard.clients === 3)).toBe(true);
  for (let count = 1; count <= 5; count++) dashboard.send("update", { count });
  expect(await within(2_000, () => tabs.every((t) => t.seen.length === 5))).toBe(true);
  for (const tab of tabs) {
    expect(tab.seen.map((e) => JSON.parse(e.data).count)).toEqual([1, 2, 3, 4, 5]);
  }
});

test("scenario 4: a client that reconnects gets exactly the events it missed, once, in order", async () => {
  const channel = createChannel({ heartbeat: 0, replay: 20, retry: 500 });
  // Each connect's Last-Event-ID and how many events had been sent by then, so
  // the test can tell a replay from events that simply arrived live.
  const connects: [string | null, number][] = [];
  let sent = 0;
  const { server } = serve("tcp", (req, srv) => {
    connects.push([req.headers.get("Last-Event-ID"), sent]);
    return channel.connect(req, srv);
  });
  const network = await relay(server.url);
  cleanup.push(
    () => channel.close(),
    () => network.close(),
    () => server.stop(true),
  );

  const client = listen(network.url, ["n"]);
  cleanup.push(() => client.source.close());
  expect(await within(2_000, () => channel.clients === 1)).toBe(true);
  for (; sent < 3; sent++) channel.send("n", sent);
  // Cut only once the last event before the cut has arrived, or replay would
  // rightly send it again and the count below would be off.
  expect(await within(2_000, () => client.seen.length === 3)).toBe(true);

  network.cut();
  expect(await within(2_000, () => channel.clients === 0)).toBe(true);
  for (; sent < 8; sent++) channel.send("n", sent);
  expect(await within(5_000, () => client.seen.length >= 8)).toBe(true);
  const epoch = client.seen[0]!.id.slice(0, 8);
  expect(connects).toEqual([
    [null, 0],
    [`${epoch}-2`, 8],
  ]);
  await Bun.sleep(100); // anything sent twice would show up here
  expect(client.seen.map((e) => Number(e.data))).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
  expect(client.errors()).toBe(1); // the one reconnect
});

test("scenario 4: an id from a channel that no longer exists gets the new channel's whole buffer", async () => {
  const before = createChannel({ heartbeat: 0, replay: 5 });
  let channel: Channel = before;
  const { server, get } = serve("tcp", (req, srv) => channel.connect(req, srv));
  cleanup.push(
    () => channel.close(),
    () => server.stop(true),
  );

  const first = get("/");
  expect(await within(2_000, () => before.clients === 1)).toBe(true);
  before.send("old", 1);
  before.close();
  const staleId = parse(new Uint8Array(await (await first).arrayBuffer())).events[0]!.lastEventId;

  channel = createChannel({ heartbeat: 0, replay: 5 });
  for (let n = 0; n < 3; n++) channel.send("new", n);
  const response = get("/", { headers: { "Last-Event-ID": staleId } });
  expect(await within(2_000, () => channel.clients === 1)).toBe(true);
  channel.close();
  const replayed = parse(new Uint8Array(await (await response).arrayBuffer())).events;
  expect(replayed.map((e) => e.data)).toEqual(["0", "1", "2"]);
});

// README.md#one-channel-per-user, adapted: userOf reads ?user=, grace is 500 ms,
// and server and notify come back from a function so the test can use them.
function perUserApp(grace = 500) {
  type Notifications = { notice: { text: string } };
  const channels = new Map<string, Channel<Notifications>>();
  const timers = new Map<string, Timer>();
  const userOf = (req: Request) => new URL(req.url).searchParams.get("user")!;

  function channelFor(user: string): Channel<Notifications> {
    clearTimeout(timers.get(user)); // reconnecting within the grace keeps the channel
    timers.delete(user);
    const existing = channels.get(user);
    if (existing) return existing;

    const channel = createChannel<Notifications>({
      replay: 50,
      onEmpty() {
        clearTimeout(timers.get(user));
        const timer = setTimeout(() => {
          timers.delete(user);
          if (channel.clients > 0) return;
          channel.close();
          channels.delete(user);
        }, grace);
        timers.set(user, timer);
      },
    });
    channels.set(user, channel);
    return channel;
  }

  const server = Bun.serve({
    port: 0,
    routes: {
      "/notifications": (req, server) => channelFor(userOf(req)).connect(req, server),
    },
  });

  // Sending never creates a channel: a user with no tab open gets nothing.
  function notify(user: string, text: string) {
    channels.get(user)?.send("notice", { text });
  }

  return { server, notify, channels };
}

test("scenario 3: per-user channels reach only their user and are dropped after the grace", async () => {
  const { server, notify, channels } = perUserApp();
  cleanup.push(() => server.stop(true));
  const tab = (user: string) => {
    const t = listen(new URL(`/notifications?user=${user}`, server.url), ["notice"]);
    cleanup.push(() => t.source.close());
    return t;
  };

  notify("nobody", "hello");
  expect(channels.size).toBe(0);

  const ann = tab("ann");
  const bob = tab("bob");
  expect(await within(2_000, () => channels.get("ann")?.clients === 1)).toBe(true);
  expect(await within(2_000, () => channels.get("bob")?.clients === 1)).toBe(true);
  notify("ann", "for ann");
  expect(await within(2_000, () => ann.seen.length === 1)).toBe(true);
  await Bun.sleep(50);
  expect(bob.seen).toEqual([]);

  // Leave, come back within the grace, leave again: the grace restarts.
  const annChannel = channels.get("ann");
  ann.source.close();
  expect(await within(2_000, () => annChannel!.clients === 0)).toBe(true);
  await Bun.sleep(300);
  const again = tab("ann");
  expect(await within(2_000, () => annChannel!.clients === 1)).toBe(true);
  expect(channels.get("ann")).toBe(annChannel);
  again.source.close();
  expect(await within(2_000, () => annChannel!.clients === 0)).toBe(true);
  await Bun.sleep(300); // past the first grace, inside the second
  expect(channels.get("ann")).toBe(annChannel);
  expect(await within(1_000, () => !channels.has("ann"))).toBe(true);
  expect(annChannel!.closed).toBe(true);
  expect(channels.has("bob")).toBe(true);

  bob.source.close();
  expect(await within(2_000, () => channels.size === 0)).toBe(true);
});

// Scenario 2, idle: EventSource reconnects on its own, so "still connected"
// would prove nothing. The oracle is the server: one connect, ever.
for (const listener of listeners) {
  slowly(
    `scenario 2: an idle dashboard tab stays connected for 2 minutes (${listener})`,
    async () => {
      const result = await idleTab(listener, {}, 120_000);
      expect(result).toEqual({ connects: 1, errors: 0, alwaysOne: true });
    },
    130_000,
  );
}

slowly(
  "control: with no heartbeat an idle unix tab is dropped and reconnects",
  async () => {
    const result = await idleTab("unix", { heartbeat: 0, retry: 100 }, 15_000);
    expect(result.connects).toBeGreaterThanOrEqual(2);
  },
  20_000,
);

async function idleTab(
  listener: Listener,
  options: { heartbeat?: number; retry?: number },
  ms: number,
) {
  const channel = createChannel(options);
  let connects = 0;
  const { server, get } = serve(listener, (req, srv) => {
    connects++;
    return channel.connect(req, srv);
  });
  // Through support's get, so the unix listener is reached over its socket.
  const tab = listen("http://localhost/", [], {
    fetch: (url, init) => get(new URL(url).pathname, init as RequestInit),
  });
  try {
    let alwaysOne = await within(2_000, () => channel.clients === 1);
    for (const end = Date.now() + ms; Date.now() < end;) {
      await Bun.sleep(1_000);
      if (channel.clients !== 1 && options.heartbeat !== 0) alwaysOne = false;
    }
    return { connects, errors: tab.errors(), alwaysOne };
  } finally {
    tab.source.close();
    channel.close();
    await server.stop(true);
  }
}

// Scenario 5: a stalled client is cut off without holding up the others, and the
// README shutdown order completes with a stalled client still connected.
for (const drain of [true, false]) {
  slowly(
    drain
      ? "scenario 5: a stalled client is cut off; shutdown completes with another one stalled"
      : "control: without the drain timeout, shutdown is still waiting at 10 s",
    async () => {
      const fill = "x".repeat(16 * 1024);
      const timeouts = new Map<Request, number[]>();
      const recording = (srv: ServerLike, path: string): ServerLike => ({
        timeout(req, seconds) {
          timeouts.set(req, [...(timeouts.get(req) ?? []), seconds]);
          // The control drops every re-arm but the first, as M2's G6 control does.
          if (drain || path !== "/b" || seconds === 0) srv.timeout(req, seconds);
        },
      });
      const a = createChannel({ heartbeat: 0 });
      const b = createChannel({ heartbeat: 0, maxBuffered: 8 << 20 });
      const requests: Record<string, Request> = {};
      const { server, get, stall } = serve("tcp", (req, srv) => {
        const path = new URL(req.url).pathname;
        if (path.startsWith("/stalled")) requests[path] = req;
        const channel = path.endsWith("b") ? b : a;
        return channel.connect(req, recording(srv, path.endsWith("b") ? "/b" : "/a"));
      });
      const sockets: Socket[] = [];
      try {
        // Channel A: a reader and a stalled socket, 16 KiB every 1 ms until the cut-off.
        const reader = get("/a").then((r) => r.text());
        await within(2_000, () => a.clients === 1);
        sockets.push(stall("/stalled-a"));
        await within(2_000, () => a.clients === 2);
        let sent = 0;
        while (a.clients === 2) {
          a.send("fill", fill);
          sent++;
          await Bun.sleep(1);
        }
        const stalledA = requests["/stalled-a"]!;
        expect(timeouts.get(stalledA)).toEqual([0, 1]); // the slow path
        expect(await within(10_000, () => server.pendingRequests === 1)).toBe(true);

        // Channel B: a second stalled socket holding at least 3 MiB in its queue (F4).
        sockets.push(stall("/stalled-b"));
        await within(2_000, () => b.clients === 1);
        for (let i = 0; i < 448; i++) {
          b.send("fill", fill);
          await Bun.sleep(1);
        }
        expect(b.clients).toBe(1);

        // README.md#shutting-down.
        const stopped = server.stop();
        for (const channel of [a, b]) channel.close();
        const done = await Promise.race([
          stopped.then(() => true),
          Bun.sleep(10_000).then(() => false),
        ]);
        expect(done).toBe(drain);
        if (drain) expect((await reader).split("event: fill\n").length - 1).toBe(sent);
      } finally {
        for (const socket of sockets) socket.destroy();
        a.close();
        b.close();
        await server.stop(true);
      }
    },
    40_000,
  );
}
