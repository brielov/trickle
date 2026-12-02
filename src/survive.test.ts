// Close paths leave nothing behind (I2). One table of in-process close paths
// drives exact pairing of timers and listeners, a census of live objects and
// the JS heap over many cycles; a real server checks that requests finish.

import { heapStats } from "bun:jsc";
import { afterEach, expect, spyOn, test } from "bun:test";
import { createChannel } from "./channel.ts";
import { type CloseReason, createStream, type ServerLike, type SSEStream } from "./stream.ts";
import type { Socket } from "node:net";
import { listeners, serve, within } from "./support.ts";

const inert: ServerLike = { timeout() {} };
const slowSuite = process.env.TRICKLE_SLOW === "1";

const servers: Bun.Server<undefined>[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => s.stop(true)));
});

// Channel members leave through the same close paths. The abort, cut-off and
// pre-aborted cycles share one channel, so a member it never dropped would show
// up in the census below; each close cycle uses a channel of its own.
const room = createChannel({ maxBuffered: 64, replay: 5 });

// One cycle per in-process close path. Each checks that its body settles, the
// bug class of milestone 1: a stream only marked closed never ends its body.
const paths: Record<string, (request: Request, client: AbortController) => Promise<void>> = {
  async close(request) {
    const stream = createStream(request, inert);
    stream.close();
    expect(await stream.response.text()).toBe(":\n\n");
  },
  async using(request) {
    let response: Response;
    {
      using stream = createStream(request, inert);
      response = stream.response;
    }
    expect(await response.text()).toBe(":\n\n");
  },
  async "client abort"(request, client) {
    const stream = createStream(request, inert);
    client.abort();
    expect(stream.signal.reason).toBe("client");
    expect(await stream.response.text()).toBe(":\n\n");
  },
  async cancel(request) {
    const stream = createStream(request, inert);
    await stream.response.body!.cancel();
    expect(stream.signal.reason).toBe("client");
  },
  async "pre-aborted"(request, client) {
    client.abort();
    const stream = createStream(request, inert);
    expect(await stream.response.text()).toBe(":\n\n");
  },
  async slow(request) {
    const stream = createStream(request, inert, { maxBuffered: 64 });
    while (stream.send("m", "x".repeat(40)));
    expect(stream.signal.reason).toBe("slow");
    expect(await stream.response.text().catch(() => "errored")).toBe("errored");
  },
  async "channel: client abort"(request, client) {
    const response = room.connect(request, inert);
    client.abort();
    expect(room.clients).toBe(0);
    expect(await response.text()).toBe(":\n\n");
  },
  async "channel: close"(request) {
    const channel = createChannel();
    const response = channel.connect(request, inert);
    channel.close();
    expect(await response.text()).toBe(":\n\n");
  },
  async "channel: cut off"(request) {
    const response = room.connect(request, inert);
    while (room.clients > 0) room.send("m", "x".repeat(40));
    expect(await response.text().catch(() => "errored")).toBe("errored");
  },
  async "channel: pre-aborted"(_, client) {
    client.abort();
    // A valid id, so the pre-aborted connect also walks the replay.
    const request = new Request("http://x/", {
      headers: { "Last-Event-ID": "zzzzzzzz-0" },
      signal: client.signal,
    });
    const response = room.connect(request, inert);
    expect(room.clients).toBe(0);
    expect(await response.text()).toBe(":\n\n");
  },
};

async function cycles(n: number, onRequest: (request: Request) => void = () => {}) {
  const run = Object.values(paths);
  for (let i = 0; i < n; i++) {
    const client = new AbortController();
    const request = new Request("http://x/", { signal: client.signal });
    onRequest(request);
    await run[i % run.length]!(request, client);
  }
}

test("every close path clears its heartbeat and removes its abort listener", async () => {
  const started = spyOn(globalThis, "setInterval");
  const cleared = spyOn(globalThis, "clearInterval");
  const attached = new Set<unknown>();
  try {
    await cycles(1_000, (request) => {
      // Scoped to the request's own signal: listeners the test or the runtime
      // add elsewhere are not the stream's.
      spyOn(request.signal, "addEventListener").mockImplementation(function (
        this: AbortSignal,
        type: string,
        listener: unknown,
        options?: unknown,
      ) {
        attached.add(listener);
        EventTarget.prototype.addEventListener.call(
          this,
          type,
          listener as never,
          options as never,
        );
      });
      spyOn(request.signal, "removeEventListener").mockImplementation(function (
        this: AbortSignal,
        type: string,
        listener: unknown,
      ) {
        attached.delete(listener);
        EventTarget.prototype.removeEventListener.call(this, type, listener as never);
      });
    });
    const live = new Set(started.mock.results.map((r) => r.value));
    for (const [handle] of cleared.mock.calls) live.delete(handle);
    expect(started.mock.calls.length).toBeGreaterThan(0);
    expect(live.size).toBe(0);
    expect(attached.size).toBe(0);
  } finally {
    started.mockRestore();
    cleared.mockRestore();
  }
});

// Spies retain their arguments, so the census runs without them.
test("closed streams are collected", async () => {
  const live = () => {
    Bun.gc(true);
    const counts = heapStats().objectTypeCounts as Record<string, number | undefined>;
    return [counts.ReadableStream ?? 0, counts.AbortSignal ?? 0];
  };
  await cycles(100);
  const [streams, signals] = live();
  await cycles(1_000);
  const [streamsAfter, signalsAfter] = live();
  expect(Math.abs(streamsAfter! - streams!)).toBeLessThanOrEqual(5);
  expect(Math.abs(signalsAfter! - signals!)).toBeLessThanOrEqual(5);
});

// The JS heap, not RSS: RSS swings by about 4 MB over these cycles even for a
// bare ReadableStream that trickle never touches (docs/perf-log.md, M2 churn).
test.skipIf(!slowSuite)(
  "the heap stays flat over 10,000 close cycles",
  async () => {
    const heap = () => {
      Bun.gc(true);
      return heapStats().heapSize;
    };
    await cycles(1_000);
    const before = heap();
    await cycles(10_000);
    expect(heap() - before).toBeLessThanOrEqual(1024 * 1024);
  },
  { timeout: 60_000 },
);

test("on a real server every close path finishes its request", async () => {
  // fetch retries a request whose reused connection was reset, so each stream
  // is matched to its own handler call instead of counting fetches.
  const streams: [string, SSEStream][] = [];
  const channel = createChannel();
  const { server, get } = serve("tcp", (req, srv) => {
    const path = new URL(req.url).pathname;
    if (path === "/channel") return channel.connect(req, srv);
    const stream = createStream(req, srv, path === "/slow" ? { maxBuffered: 64 } : {});
    streams.push([path, stream]);
    const response = stream.response;
    if (path === "/close") stream.close();
    if (path === "/using") {
      using _ = stream;
    }
    // Nothing drains within one tick (F8), so the burst outruns the reader.
    if (path === "/slow") while (stream.send("m", "x".repeat(40)));
    return response;
  });
  servers.push(server);

  const read = (path: string) => get(path).then((r) => r.text());
  const readThenAbort = async (path: string) => {
    const client = new AbortController();
    const res = await get(path, { signal: client.signal });
    await res.body!.getReader().read();
    client.abort();
  };
  const cases: [path: string, reason: CloseReason, run: () => Promise<unknown>][] = [
    ["/close", "closed", () => read("/close")],
    ["/using", "closed", () => read("/using")],
    ["/slow", "slow", () => read("/slow").catch(() => "errored")],
    ["/abort", "client", () => readThenAbort("/abort")],
  ];
  // Channel streams have no handle with a reason; channel.clients and
  // pendingRequests below are their check.
  const runs = [...cases.map(([, , run]) => run), () => readThenAbort("/channel")];
  for (const run of runs) {
    for (let batch = 0; batch < 4; batch++) await Promise.all(Array.from({ length: 50 }, run));
  }

  await within(7_000, () => server.pendingRequests === 0);
  expect(server.pendingRequests).toBe(0);
  expect(channel.clients).toBe(0);
  expect(streams.length).toBeGreaterThanOrEqual(800);
  const expected = new Map(cases.map(([path, reason]) => [path, reason]));
  for (const [path, stream] of streams) {
    expect([path, stream.signal.reason]).toEqual([path, expected.get(path)]);
  }
}, 15_000);

// Bun prints the reason of a body that fails before its first read, once per
// client. A cut-off inside the handler must stay out of the server's log.
test("a slow cut-off before the response is returned prints nothing", async () => {
  const script = `
    import { createStream } from ${JSON.stringify(import.meta.dir + "/stream.ts")};
    const server = Bun.serve({ port: 0, fetch(req, srv) {
      const stream = createStream(req, srv, { maxBuffered: 64 });
      while (stream.send("m", "x".repeat(40)));
      return stream.response;
    } });
    await Promise.all([1, 2, 3].map(() => fetch(server.url).then((r) => r.text()).catch(() => {})));
    await server.stop(true);
  `;
  const child = Bun.spawn([process.execPath, "-e", script], { stdout: "pipe", stderr: "pipe" });
  expect(await child.exited).toBe(0);
  expect(await new Response(child.stderr).text()).toBe("");
});

// Six megabytes in one tick against an 8 MiB limit: a graceful close delivers
// all of it to a client that reads.
test("close() on a reading client delivers everything queued", async () => {
  const frames = Array.from({ length: 375 }, (_, i) => String(i).padEnd(16_000, "y"));
  const { server, get } = serve("tcp", (req, srv) => {
    const stream = createStream(req, srv, { maxBuffered: 8 << 20 });
    for (const frame of frames) stream.send("big", frame);
    stream.close();
    return stream.response;
  });
  servers.push(server);
  const expected = ":\n\n" + frames.map((f) => `event: big\ndata: ${f}\n\n`).join("");
  expect(await (await get("/")).text()).toBe(expected);
});

// The slow suite: real sockets and Bun's idle timeout, so each scenario takes
// seconds. Each runs on its own server, concurrently with the others.
const slowly = slowSuite ? test.concurrent : test.skip;
const fill = "x".repeat(16 * 1024);

/** Sends `event` every `ms` until the stream closes; returns how many were sent. */
function pump(stream: SSEStream, event: string, data: string | (() => unknown), ms: number) {
  let sent = 0;
  const timer = setInterval(() => {
    if (stream.send(event, typeof data === "string" ? data : data())) sent++;
    else clearInterval(timer);
  }, ms);
  return () => sent;
}

const count = (text: string, event: string) => text.split(`event: ${event}\n`).length - 1;

for (const listener of listeners) {
  slowly(
    `a quiet stream with default options stays open for 30 s (${listener})`,
    async () => {
      let stream!: SSEStream;
      let ticks = () => 0;
      const { server, get } = serve(listener, (req, srv) => {
        stream = createStream(req, srv);
        // On unix, an event 100 ms after every third heartbeat: the two must not
        // interfere, and 15 s apart, events alone would not outlast Bun's idle timeout.
        if (listener === "unix") setTimeout(() => (ticks = pump(stream, "tick", "t", 15_000)), 100);
        return stream.response;
      });
      try {
        const body = get("/")
          .then((r) => r.text())
          .catch(() => "reset");
        await Bun.sleep(30_000);
        expect(stream.closed).toBe(false);
        stream.close();
        const text = await body;
        expect(text).not.toBe("reset");
        expect(count(text, "tick")).toBe(ticks());
      } finally {
        await server.stop(true);
      }
    },
    40_000,
  );

  slowly(
    `a client that stops reading is cut off as slow; a reader is not (${listener})`,
    async () => {
      const bound = listener === "tcp" ? 10_000 : 16_000;
      const streams: Record<string, SSEStream> = {};
      let read = () => 0;
      let socket: Socket | undefined;
      const { server, get, stall } = serve(listener, (req, srv) => {
        const path = new URL(req.url).pathname;
        const stream = createStream(req, srv, path === "/stalled" ? { maxBuffered: 65_536 } : {});
        streams[path] = stream;
        if (path === "/stalled") pump(stream, "fill", fill, 1);
        else read = pump(stream, "n", "1", 100);
        return stream.response;
      });
      try {
        const reader = get("/reader").then((r) => r.text());
        socket = stall("/stalled");
        expect(await within(2_000, () => server.pendingRequests === 2)).toBe(true);
        // Released: the stalled stream closed and only the reader's request remains.
        const released = () => streams["/stalled"]?.closed === true && server.pendingRequests === 1;
        expect(await within(bound, released)).toBe(true);
        expect(streams["/stalled"]!.signal.reason).toBe("slow");
        expect(streams["/reader"]!.closed).toBe(false);
        streams["/reader"]!.close();
        expect(count(await reader, "n")).toBe(read());
      } finally {
        socket?.destroy();
        await server.stop(true);
      }
    },
    30_000,
  );
}

slowly(
  "control: without heartbeat a quiet unix stream is reset by 15 s",
  async () => {
    let stream: SSEStream | undefined;
    const { server, get } = serve("unix", (req, srv) => {
      stream = createStream(req, srv, { heartbeat: 0 });
      return stream.response;
    });
    try {
      const body = get("/")
        .then((r) => r.text())
        .catch(() => "reset");
      expect(await within(15_000, () => stream?.closed === true)).toBe(true);
      expect(stream!.signal.reason).toBe("client");
      expect(await body).toBe("reset");
    } finally {
      await server.stop(true);
    }
  },
  20_000,
);

slowly(
  "control: with no limit a stalled client is never cut off as slow",
  async () => {
    let stream: SSEStream | undefined;
    const { server, stall } = serve("tcp", (req, srv) => {
      stream = createStream(req, srv, { maxBuffered: Number.MAX_SAFE_INTEGER });
      pump(stream, "fill", fill, 1);
      return stream.response;
    });
    const socket = stall("/");
    try {
      await Bun.sleep(4_000);
      expect(stream?.signal.aborted).toBe(false);
    } finally {
      stream?.close();
      socket.destroy();
      await server.stop(true);
    }
  },
  10_000,
);

// G6: a stalled client below its limit, closed gracefully. 7 MiB is more than
// loopback can absorb (F4), so at least 3 MiB is still queued at close.
// The control keeps server.timeout(req, 0) but drops the drain re-arm.
for (const drain of [true, false]) {
  slowly(
    drain
      ? "close() releases a stalled client below its limit within 10 s"
      : "control: without the drain timeout a closed stalled client is still held at 10 s",
    async () => {
      let stream: SSEStream | undefined;
      const { server, stall } = serve("tcp", (req, srv) => {
        const target: ServerLike = drain
          ? srv
          : { timeout: (r, seconds) => seconds === 0 && srv.timeout(r, 0) };
        stream = createStream(req, target, { maxBuffered: 8 << 20 });
        return stream.response;
      });
      const socket = stall("/");
      try {
        expect(await within(2_000, () => stream !== undefined)).toBe(true);
        let accepted = 0;
        for (let i = 0; i < 448; i++) {
          if (stream!.send("fill", fill)) accepted++;
          await Bun.sleep(1);
        }
        expect(accepted).toBe(448);
        stream!.close();
        expect(await within(10_000, () => server.pendingRequests === 0)).toBe(drain);
      } finally {
        socket.destroy();
        await server.stop(true);
      }
    },
    20_000,
  );
}
