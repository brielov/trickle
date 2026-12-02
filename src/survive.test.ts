// Close paths leave nothing behind (I2). One table of close paths drives every
// check: exact pairing of timers and listeners, a census of live objects, RSS
// over many cycles, and, against a real server, requests that finish.

import { heapStats } from "bun:jsc";
import { afterEach, expect, spyOn, test } from "bun:test";
import { type CloseReason, createStream, type ServerLike, type SSEStream } from "./stream.ts";

const inert: ServerLike = { timeout() {} };
const slowSuite = process.env.TRICKLE_SLOW === "1";

const servers: Bun.Server<undefined>[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => s.stop(true)));
});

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
  async "pre-aborted"(_, client) {
    client.abort();
    const stream = createStream(new Request("http://x/", { signal: client.signal }), inert);
    expect(await stream.response.text()).toBe(":\n\n");
  },
  async slow(request) {
    const stream = createStream(request, inert, { maxBuffered: 64 });
    while (stream.send("m", "x".repeat(40)));
    expect(stream.signal.reason).toBe("slow");
    expect(await stream.response.text().catch(() => "errored")).toBe("errored");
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
  const listeners = new Set<unknown>();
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
        listeners.add(listener);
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
        listeners.delete(listener);
        EventTarget.prototype.removeEventListener.call(this, type, listener as never);
      });
    });
    const live = new Set(started.mock.results.map((r) => r.value));
    for (const [handle] of cleared.mock.calls) live.delete(handle);
    expect(started.mock.calls.length).toBeGreaterThan(0);
    expect(live.size).toBe(0);
    expect(listeners.size).toBe(0);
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
// bare ReadableStream that trickle never touches (docs/perf-log.md).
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
  const expected: Record<string, CloseReason> = {
    "/close": "closed",
    "/using": "closed",
    "/slow": "slow",
    "/abort": "client",
  };
  const streams: [string, SSEStream][] = [];
  const server = Bun.serve({
    port: 0,
    fetch(req, srv) {
      const path = new URL(req.url).pathname;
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
    },
  });
  servers.push(server);

  const fetchAll = (path: string) => fetch(new URL(path, server.url)).then((r) => r.text());
  const abortAfterOpener = async () => {
    const client = new AbortController();
    const res = await fetch(new URL("/abort", server.url), { signal: client.signal });
    await res.body!.getReader().read();
    client.abort();
  };
  const runs: Record<string, () => Promise<unknown>> = {
    "/close": () => fetchAll("/close"),
    "/using": () => fetchAll("/using"),
    "/slow": () => fetchAll("/slow").catch(() => "errored"),
    "/abort": abortAfterOpener,
  };
  for (const run of Object.values(runs)) {
    for (let batch = 0; batch < 4; batch++) {
      await Promise.all(Array.from({ length: 50 }, run));
    }
  }

  const deadline = Date.now() + 7_000;
  while (server.pendingRequests > 0 && Date.now() < deadline) await Bun.sleep(50);
  expect(server.pendingRequests).toBe(0);
  expect(streams.length).toBeGreaterThanOrEqual(800);
  for (const [path, stream] of streams)
    expect([path, stream.signal.reason]).toEqual([path, expected[path]]);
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
