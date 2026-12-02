// End-to-end: real Bun.serve, real fetch, bytes compared exactly.

import { afterEach, describe, expect, test } from "bun:test";
import { encodeEvent, opener } from "./encode.ts";
import {
  createStream,
  openPipe,
  type Pipe,
  type ServerLike,
  type SSEStream,
  streamSettings,
} from "./stream.ts";

const text = (...frames: Uint8Array[]) => frames.map((f) => new TextDecoder().decode(f)).join("");
const inert: ServerLike = { timeout() {} };

const servers: Bun.Server<undefined>[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => s.stop(true)));
});

function serve(fetch: (req: Request, server: Bun.Server<undefined>) => Response) {
  const server = Bun.serve({ port: 0, fetch });
  servers.push(server);
  return server;
}

const aborted = (stream: SSEStream) =>
  new Promise<unknown>((resolve) =>
    stream.signal.addEventListener("abort", () => resolve(stream.signal.reason)),
  );

test("scenario 1: ten progress events, then a clean end", async () => {
  let stream!: SSEStream;
  const server = serve((req, srv) => {
    stream = createStream(req, srv);
    for (let i = 1; i <= 10; i++) stream.send("progress", { pct: i * 10 });
    stream.close();
    return stream.response;
  });

  const body = await (await fetch(server.url)).text();
  const frames = Array.from({ length: 10 }, (_, i) =>
    encodeEvent("progress", { pct: (i + 1) * 10 }),
  );
  expect(body).toBe(text(opener, ...frames));
  expect(stream.signal.reason).toBe("closed");
  expect(stream.send("progress", {})).toBe(false);
  expect(server.pendingRequests).toBe(0);
});

test("events sent after the response is returned arrive in order", async () => {
  const server = serve((req, srv) => {
    const stream = createStream(req, srv);
    setTimeout(() => {
      stream.send("a", 1, { id: "1" });
      stream.comment("note");
      stream.close();
    }, 20);
    return stream.response;
  });
  expect(await (await fetch(server.url)).text()).toBe(
    ":\n\nid: 1\nevent: a\ndata: 1\n\n: note\n\n",
  );
});

test("retry is sent as the opening frame", async () => {
  const server = serve((req, srv) => {
    const stream = createStream(req, srv, { retry: 3000 });
    stream.close();
    return stream.response;
  });
  expect(await (await fetch(server.url)).text()).toBe("retry: 3000\n\n");
});

test("user headers are kept; the SSE headers win", async () => {
  const server = serve((req, srv) => {
    const stream = createStream(req, srv, {
      headers: { "content-type": "text/plain", "access-control-allow-origin": "*" },
    });
    stream.close();
    return stream.response;
  });
  const res = await fetch(server.url);
  expect(res.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
  expect(res.headers.get("cache-control")).toBe("no-cache, no-transform");
  expect(res.headers.get("x-accel-buffering")).toBe("no");
  expect(res.headers.get("access-control-allow-origin")).toBe("*");
  await res.text();
});

test("a client that leaves closes the stream with reason client", async () => {
  let stream!: SSEStream;
  const server = serve((req, srv) => {
    stream = createStream(req, srv);
    return stream.response;
  });
  const client = new AbortController();
  const res = await fetch(server.url, { signal: client.signal });
  await res.body!.getReader().read();
  const reason = aborted(stream);
  client.abort();
  expect(await reason).toBe("client");
  expect(stream.closed).toBe(true);
  expect(stream.send("late", 1)).toBe(false);
});

test("a request that is already aborted gives a closed stream with only the opener", async () => {
  const request = new Request("http://x/", { signal: AbortSignal.abort() });
  const stream = createStream(request, inert);
  expect(stream.closed).toBe(true);
  expect(stream.signal.reason).toBe("client");
  expect(await stream.response.text()).toBe(":\n\n");
});

test("invalid arguments throw and write nothing", async () => {
  let stream!: SSEStream;
  const server = serve((req, srv) => {
    stream = createStream(req, srv);
    expect(() => stream.send("bad\nname", 1)).toThrow(TypeError);
    expect(() => stream.send("m", undefined)).toThrow(TypeError);
    expect(() => stream.send("m", 1, { id: "a\rb" })).toThrow(TypeError);
    expect(() => stream.send("m", 1, { retry: -5 })).toThrow(RangeError);
    expect(() => stream.comment(5 as unknown as string)).toThrow(TypeError);
    expect(stream.closed).toBe(false);
    stream.send("ok", 1);
    stream.close();
    return stream.response;
  });
  expect(await (await fetch(server.url)).text()).toBe(text(opener, encodeEvent("ok", 1)));
});

test("invalid options throw before anything is set up", () => {
  const request = new Request("http://x/");
  let calls = 0;
  const counting: ServerLike = {
    timeout() {
      calls++;
    },
  };
  expect(() => createStream(request, counting, { retry: 1.5 })).toThrow(RangeError);
  expect(() => createStream(request, counting, { retry: "1" as unknown as number })).toThrow(
    TypeError,
  );
  for (const name of ["heartbeat", "maxBuffered"]) {
    for (const bad of [-1, 1.5, Number.NaN, 2 ** 53]) {
      expect(() => createStream(request, counting, { [name]: bad })).toThrow(RangeError);
    }
    expect(() => createStream(request, counting, { [name]: "1" })).toThrow(
      `${name} must be a number`,
    );
  }
  expect(() => createStream(request, counting, { heartbeat: 2 ** 31 })).toThrow(RangeError);
  expect(() =>
    createStream(request, counting, { headers: 5 as unknown as Bun.HeadersInit }),
  ).toThrow("headers must be a HeadersInit");
  expect(calls).toBe(0);
});

test("a missing request, server or options object is named in the error", () => {
  const request = new Request("http://x/");
  const missing = undefined as unknown as Request;
  expect(() => createStream(missing, inert)).toThrow("request must be a Request");
  expect(() => createStream(request, undefined as unknown as ServerLike)).toThrow(
    "server must be a Bun server",
  );
  expect(() => createStream(request, inert, null as unknown as {})).toThrow(
    "options must be an object",
  );
});

test("invalid arguments still throw on a closed stream", () => {
  const stream = createStream(new Request("http://x/"), inert);
  stream.close();
  expect(() => stream.send("", 1)).toThrow(TypeError);
  expect(stream.send("m", 1)).toBe(false);
  expect(stream.comment()).toBe(false);
});

test("using closes the stream at the end of the block", () => {
  let signal!: AbortSignal;
  {
    using stream = createStream(new Request("http://x/"), inert);
    signal = stream.signal;
    expect(signal.aborted).toBe(false);
  }
  expect(signal.reason).toBe("closed");
});

test("close is idempotent and a later client abort changes nothing", async () => {
  const client = new AbortController();
  const stream = createStream(new Request("http://x/", { signal: client.signal }), inert);
  stream.close();
  stream.close();
  client.abort();
  expect(stream.signal.reason).toBe("closed");
  expect(await stream.response.text()).toBe(":\n\n");
});

test("a client that stops reading is cut off as slow and its socket released", async () => {
  const timeouts: number[] = [];
  const recording: ServerLike = {
    timeout(_, seconds) {
      timeouts.push(seconds);
    },
  };
  const stream = createStream(new Request("http://x/"), recording, {
    maxBuffered: 64,
    heartbeat: 0,
  });
  const reason = aborted(stream);
  // Nothing reads, so nothing drains (F8). The opener (3 B) and a 61-byte frame
  // fill the queue to exactly maxBuffered: a write is still accepted there, and
  // the next one finds the queue over the limit.
  expect(stream.send("m", "x".repeat(44))).toBe(true);
  expect(stream.send("m", "x")).toBe(true);
  expect(stream.send("m", "x")).toBe(false);
  expect(await reason).toBe("slow");
  expect(stream.send("m", "x")).toBe(false);
  expect(timeouts).toEqual([0, 1]);
  expect(await stream.response.text().then(String, () => "errored")).toBe("errored");
});

test("an event larger than maxBuffered still reaches a reading client", async () => {
  const big = "x".repeat(65);
  const server = serve((req, srv) => {
    const stream = createStream(req, srv, { maxBuffered: 64 });
    expect(stream.send("big", big)).toBe(true);
    stream.close();
    return stream.response;
  });
  expect(await (await fetch(server.url)).text()).toBe(text(opener, encodeEvent("big", big)));
});

test("the heartbeat writes a comment on every tick", async () => {
  let stream!: SSEStream;
  const server = serve((req, srv) => {
    stream = createStream(req, srv, { heartbeat: 50 });
    return stream.response;
  });
  const reader = (await fetch(server.url)).body!.getReader();
  const decoder = new TextDecoder();
  let seen = "";
  const deadline = Date.now() + 500;
  while (!seen.startsWith(":\n\n:\n\n") && Date.now() < deadline) {
    seen += decoder.decode((await reader.read()).value);
  }
  stream.close();
  expect(seen.startsWith(":\n\n:\n\n")).toBe(true);
});

// Treating 0 as the default would pass here; the idle test below catches it,
// because heartbeats would keep its control stream alive.
test("heartbeat 0 writes no comments", async () => {
  const stream = createStream(new Request("http://x/"), inert, { heartbeat: 0 });
  await Bun.sleep(30);
  stream.close();
  expect(await stream.response.text()).toBe(":\n\n");
});

// F1: Bun resets a stream that is silent for 10 s. The control proves the
// oracle can fail: the same stream without server.timeout must be reset.
test(
  "a quiet stream stays open past Bun's idle timeout; without server.timeout it does not",
  async () => {
    const live: SSEStream[] = [];
    const server = serve((req, srv) => {
      // No heartbeat: this test isolates server.timeout.
      const target = new URL(req.url).pathname === "/control" ? inert : srv;
      const stream = createStream(req, target, { heartbeat: 0 });
      live.push(stream);
      return stream.response;
    });

    const read = async (path: string) => {
      try {
        return await (await fetch(new URL(path, server.url))).text();
      } catch {
        return "reset";
      }
    };
    const kept = read("/kept");
    const control = read("/control");

    await Bun.sleep(15_000);
    for (const stream of live) {
      stream.send("late", "still here");
      stream.close();
    }
    expect(await kept).toBe(text(opener, encodeEvent("late", "still here")));
    expect(await control).toBe("reset");
  },
  { timeout: 20_000 },
);

// README.md#Usage, adapted: imports ./stream.ts instead of "trickle", listens on
// port 0, and sleeps 1 ms instead of 100 ms between events.
test("the README usage example runs", async () => {
  const server = Bun.serve({
    port: 0,
    routes: {
      "/progress": (req, server) => {
        const stream = createStream(req, server);

        void (async () => {
          for (let pct = 10; pct <= 100; pct += 10) {
            if (!stream.send("progress", { pct })) return; // the client left
            await Bun.sleep(1);
          }
          stream.close();
        })();

        return stream.response;
      },
    },
  });
  servers.push(server);
  const body = await (await fetch(new URL("/progress", server.url))).text();
  expect(body.match(/event: progress/g)).toHaveLength(10);
  expect(body.endsWith('data: {"pct":100}\n\n')).toBe(true);
});

// The internal pipe a channel opens its streams with.
describe("openPipe", () => {
  /** Opens a pipe and records every onClose call with the reason at that moment. */
  function open(request = new Request("http://x/"), options = {}, server: ServerLike = inert) {
    const calls: [Pipe, unknown][] = [];
    const settings = streamSettings({ heartbeat: 0, ...options });
    const pipe = openPipe(request, server, settings, new Headers(), (p) =>
      calls.push([p, p.signal.reason]),
    );
    return { pipe, calls };
  }

  test("onClose runs once, with its pipe, on every close path", async () => {
    const closed = open();
    closed.pipe.close("closed");
    closed.pipe.close("closed");
    expect(closed.calls).toEqual([[closed.pipe, "closed"]]);

    const client = new AbortController();
    const left = open(new Request("http://x/", { signal: client.signal }));
    client.abort();
    expect(left.calls).toEqual([[left.pipe, "client"]]);

    const cancelled = open();
    await cancelled.pipe.response.body!.cancel();
    expect(cancelled.calls).toEqual([[cancelled.pipe, "client"]]);

    // The opener alone is over a limit of 0, so the first checked write cuts it off.
    const slow = open(undefined, { maxBuffered: 0 });
    expect(slow.pipe.write(new Uint8Array(8))).toBe(false);
    expect(slow.calls).toEqual([[slow.pipe, "slow"]]);
  });

  test("a pre-aborted request closes during open, and replay on it does nothing", async () => {
    const { pipe, calls } = open(new Request("http://x/", { signal: AbortSignal.abort() }));
    expect(calls).toEqual([[pipe, "client"]]);
    pipe.replay(new Uint8Array(8));
    expect(await pipe.response.text()).toBe(":\n\n");
  });

  test("onClose runs even when the server's timeout throws", () => {
    const throwing: ServerLike = {
      timeout(_, seconds) {
        if (seconds > 0) throw new Error("boom");
      },
    };
    const { pipe, calls } = open(undefined, {}, throwing);
    expect(() => pipe.close("closed")).toThrow("boom");
    expect(calls).toEqual([[pipe, "closed"]]);

    const slow = open(undefined, { maxBuffered: 0 }, throwing);
    expect(() => slow.pipe.write(new Uint8Array(8))).toThrow("boom");
    expect(slow.calls).toEqual([[slow.pipe, "slow"]]);
  });

  test("replayed bytes are forgiven by the slow check until they drain", async () => {
    const { pipe } = open(undefined, { maxBuffered: 16 });
    for (let i = 0; i < 10; i++) pipe.replay(new Uint8Array(16));
    expect(pipe.write(new Uint8Array(16))).toBe(true);
    expect(pipe.closed).toBe(false);

    // Draining everything shrinks the credit to 0; the limit then applies to new bytes alone.
    const reader = pipe.response.body!.getReader();
    for (let i = 0; i < 12; i++) await reader.read();
    expect(pipe.write(new Uint8Array(16))).toBe(true);
    expect(pipe.write(new Uint8Array(16))).toBe(true);
    expect(pipe.write(new Uint8Array(16))).toBe(false);
    expect(pipe.signal.reason).toBe("slow");
  });
});
