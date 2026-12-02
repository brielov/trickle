// Memory and fan-out with many SSE clients (architecture F5, M3 workloads).
//
//   bun bench/fanout.ts idle [clients]         server RSS per idle stream, default options
//   bun bench/fanout.ts broadcast [clients]    100 events, 50 ms apart, to one channel
//   bun bench/fanout.ts burst [clients]        1,000 events in one synchronous loop
//   bun bench/fanout.ts adversarial [clients]  broadcast, plus one stalled stream fed 16 KiB/ms
//
// Clients are raw sockets in four child processes, so their memory and CPU never
// count against the server's. Each event's data carries its send time; a child
// reports latency summaries once all its sockets have seen the last event, so
// nothing but the events crosses the network while the run is measured.

import { connect } from "node:net";
import { createChannel, createStream } from "../src/index.ts";

const [mode = "idle", ...args] = process.argv.slice(2);
const workers = 4;
const pad = "p".repeat(100); // with the id and the JSON, ~150 B per event

interface Report {
  /** Delivery latencies in ms, as seen by one child: received, median, worst. */
  count: number;
  p50: number;
  max: number;
}

async function until(check: () => boolean, ms: number, what: string) {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(20);
  }
}

const median = (xs: number[]) => xs.toSorted((a, b) => a - b)[Math.floor(xs.length / 2)]!;

// The child: opens n sockets to path and, if events > 0, measures until each has
// seen event events-1, then prints a Report. Connections are paced so the
// server's accept backlog never overflows.
async function client(port: number, n: number, path: string, events: number) {
  const latencies: number[] = [];
  let finished = 0;
  for (let i = 0; i < n; i++) {
    const socket = connect(port, "127.0.0.1");
    let buffered = "";
    socket.setEncoding("latin1");
    socket.on("data", (text: string) => {
      const now = Date.now();
      buffered += text;
      const end = buffered.lastIndexOf("\n\n");
      if (end < 0) return;
      for (const [, t, seq] of buffered.slice(0, end).matchAll(/data: \{"t":(\d+),"n":(\d+)/g)) {
        latencies.push(now - Number(t));
        if (Number(seq) === events - 1 && ++finished === n) {
          const report: Report = {
            count: latencies.length,
            p50: median(latencies),
            max: latencies.reduce((a, b) => Math.max(a, b)), // a spread of 1M+ overflows the stack
          };
          console.log(JSON.stringify(report));
          process.exit(0);
        }
      }
      buffered = buffered.slice(end + 2);
    });
    socket.on("error", (e) => {
      console.error(e.message);
      process.exit(1);
    });
    socket.write(`GET ${path} HTTP/1.1\r\nHost: x\r\n\r\n`);
    if (i % 100 === 99) await Bun.sleep(5);
  }
  await new Promise(() => {}); // hold the sockets until the parent kills us
}

/** Starts the children, n sockets in all, and returns their reports when they exit. */
function spawnClients(port: number, n: number, path: string, events = 0) {
  return Array.from({ length: workers }, (_, i) => {
    const share = Math.floor(n / workers) + (i < n % workers ? 1 : 0);
    const argv = ["client", port, share, path, events].map(String);
    return Bun.spawn([process.execPath, import.meta.path, ...argv], { stderr: "inherit" });
  });
}

/** The children's reports. A child that never sees the last event fails the run. */
async function reports(children: ReturnType<typeof spawnClients>, ms = 60_000) {
  const all = Promise.all(
    children.map(async (c) => JSON.parse(await new Response(c.stdout).text()) as Report),
  );
  let timer: Timer | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("a client never saw the last event")), ms);
  });
  return Promise.race([all, late]).finally(() => clearTimeout(timer));
}

async function idle(clients: number) {
  let streams = 0;
  const server = Bun.serve({
    port: 0,
    fetch(req, srv) {
      streams++;
      return createStream(req, srv).response;
    },
  });
  const rss = () => {
    Bun.gc(true);
    return process.memoryUsage().rss;
  };

  const before = rss();
  const children = spawnClients(server.port!, clients, "/");
  try {
    await until(() => streams === clients, 60_000, `${clients} streams`);
    await Bun.sleep(6_000); // past one heartbeat tick, so its timers are counted
    const perClient = (rss() - before) / clients / 1024;
    console.log(`idle  ${clients} clients  ${perClient.toFixed(1)} KB per client`);
  } finally {
    for (const child of children) child.kill();
    await server.stop(true);
  }
}

// broadcast, burst and adversarial share one server: a channel at /, and for
// adversarial one stalled stream at /stalled.
async function channelRun(kind: "broadcast" | "burst" | "adversarial", clients: number) {
  const events = kind === "burst" ? 1_000 : 100;
  const channel = createChannel();
  let stalled: ReturnType<typeof createStream> | undefined;
  const server = Bun.serve({
    port: 0,
    fetch(req, srv) {
      if (new URL(req.url).pathname === "/stalled") {
        stalled = createStream(req, srv, { maxBuffered: 64 << 10 });
        return stalled.response;
      }
      return channel.connect(req, srv);
    },
  });
  const readers = kind === "adversarial" ? clients - 1 : clients;
  let stalledSocket: ReturnType<typeof connect> | undefined;
  const children = spawnClients(server.port!, readers, "/", events);
  try {
    await until(() => channel.clients === readers, 60_000, `${readers} clients`);
    const results = reports(children);

    let cutAt = 0;
    let ticks = 0;
    let fed = 0;
    let released = Promise.resolve(0);
    if (kind === "adversarial") {
      stalledSocket = connect(server.port!, "127.0.0.1");
      const socket = stalledSocket;
      socket.pause();
      socket.on("error", () => {});
      socket.write("GET /stalled HTTP/1.1\r\nHost: x\r\n\r\n");
      await until(() => stalled !== undefined, 5_000, "the stalled stream");
      const fill = "x".repeat(16 << 10);
      // 16 KiB per elapsed ms, however often the timer runs: under 10k-client
      // fan-out a 1 ms interval fires only ~25 times a second. At most three
      // chunks a tick, under maxBuffered, so the socket buffers fill first as
      // they would for a real stalled client, instead of one batch cutting it off.
      const feedFrom = Date.now();
      const feed = setInterval(() => {
        ticks++;
        for (let i = 0; i < 3 && fed < (Date.now() - feedFrom + 1) * fill.length; i++) {
          if (!stalled!.send("fill", fill)) break;
          fed += fill.length;
        }
      }, 1);
      stalled!.signal.addEventListener("abort", () => {
        clearInterval(feed);
        cutAt = Date.now();
      });
      // Most of the fill before the first event, so the cut-off and the release
      // fall inside the broadcast even at 10k, where the feed runs slowest.
      // A host with smaller socket buffers may cut it off during the pre-feed;
      // the report then shows a negative time into the broadcast.
      await until(() => fed >= 2 << 20 || cutAt > 0, 10_000, "the pre-feed");
      // Released once the only open requests are the channel's readers.
      const alone = () => cutAt > 0 && server.pendingRequests === channel.clients;
      released = until(alone, 30_000, "release").then(() => Date.now() - cutAt);
    }

    const broadcastAt = Date.now();
    const sendTimes: number[] = [];
    for (let n = 0; n < events; n++) {
      const start = performance.now();
      channel.send("tick", { t: Date.now(), n, pad });
      sendTimes.push(performance.now() - start);
      if (kind !== "burst" && n < events - 1) await Bun.sleep(50);
    }
    // A cut-off happens inside send, so this counts every client cut off.
    const connected = channel.clients;
    const all = await results;
    const received = all.reduce((sum, r) => sum + r.count, 0);
    const line = [
      `${kind}  ${readers} readers  ${events} events`,
      `send p50 ${median(sendTimes).toFixed(2)} ms  max ${Math.max(...sendTimes).toFixed(2)} ms`,
      `delivery p50 ~${median(all.map((r) => r.p50))} ms  max ${Math.max(...all.map((r) => r.max))} ms`,
      `received ${received}/${readers * events}  connected after the last send ${connected}`,
    ];
    if (kind === "adversarial") {
      const releasedAfter = await released;
      const into = cutAt - broadcastAt;
      line.push(
        `stalled ${stalled!.signal.reason} ${into} ms into the ${events * 50} ms broadcast, released ${releasedAfter} ms after`,
        `fed ${(fed / 2 ** 20).toFixed(1)} MiB in ${ticks} ticks before the cut-off, 2 MiB of it before the broadcast`,
      );
    }
    console.log(line.join("\n  "));
  } finally {
    for (const child of children) child.kill();
    stalledSocket?.destroy();
    channel.close();
    await server.stop(true);
  }
}

if (mode === "client") await client(Number(args[0]), Number(args[1]), args[2]!, Number(args[3]));
else if (mode === "idle") await idle(Number(args[0] ?? 1_000));
else if (mode === "broadcast" || mode === "burst" || mode === "adversarial") {
  await channelRun(mode, Number(args[0] ?? 1_000));
} else throw new Error(`unknown mode ${mode}; expected idle, broadcast, burst or adversarial`);
