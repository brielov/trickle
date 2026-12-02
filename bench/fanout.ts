// Memory and fan-out with many SSE clients (architecture F5).
//
//   bun bench/fanout.ts idle [clients]    server RSS per idle stream, default options
//
// M3 adds the channel modes. Clients are raw sockets in four child processes,
// so their memory never counts against the server's.

import { connect } from "node:net";
import { createStream } from "../src/index.ts";

const [mode = "idle", ...args] = process.argv.slice(2);
const workers = 4;

async function until(check: () => boolean, ms: number, what: string) {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(20);
  }
}

// Opens n sockets that each request one stream and read whatever arrives.
// Connections are paced so the server's accept backlog never overflows.
async function client(port: number, n: number) {
  for (let i = 0; i < n; i++) {
    const socket = connect(port, "127.0.0.1");
    socket.on("data", () => {});
    socket.on("error", (e) => {
      console.error(e.message);
      process.exit(1);
    });
    socket.write("GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    if (i % 100 === 99) await Bun.sleep(5);
  }
  await new Promise(() => {}); // hold the sockets until the parent kills us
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
  const children = Array.from({ length: workers }, (_, i) => {
    const share = Math.floor(clients / workers) + (i < clients % workers ? 1 : 0);
    return Bun.spawn(
      [process.execPath, import.meta.path, "client", String(server.port), String(share)],
      {
        stderr: "inherit",
      },
    );
  });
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

if (mode === "client") await client(Number(args[0]), Number(args[1]));
else if (mode === "idle") await idle(Number(args[0] ?? 1_000));
else throw new Error(`unknown mode ${mode}; expected idle`);
