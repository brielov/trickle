// Test-only: the three ways Bun can serve a stream, and a client that stops
// reading. On "unix" and "clone" server.timeout(req, 0) does nothing (F2), so
// they show what the heartbeat and the slow-client limit do on their own.

import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";

export type Listener = "tcp" | "unix" | "clone";
export const listeners: Listener[] = ["tcp", "unix", "clone"];

type Handler = (req: Request, server: Bun.Server<undefined>) => Response;

export interface Served {
  server: Bun.Server<undefined>;
  get: (path: string, init?: RequestInit) => Promise<Response>;
  /** A raw HTTP/1.1 GET that never reads its response. */
  stall: (path: string) => Socket;
}

let sockets = 0;

export function serve(listener: Listener, handler: Handler): Served {
  const unix =
    listener === "unix" ? `${tmpdir()}/trickle-${process.pid}-${sockets++}.sock` : undefined;
  // A router that clones the request, as many do, hides it from server.timeout.
  const fetch: Handler =
    listener === "clone" ? (req, srv) => handler(new Request(req), srv) : handler;
  const server = unix ? Bun.serve({ unix, fetch }) : Bun.serve({ port: 0, fetch });

  return {
    server,
    get: (path, init) =>
      unix
        ? globalThis.fetch(`http://localhost${path}`, { ...init, unix })
        : globalThis.fetch(new URL(path, server.url), init),
    stall: (path) => {
      const socket = unix ? connect(unix) : connect(Number(server.port), "127.0.0.1");
      socket.pause();
      // The server resets a stalled socket by design; that is the outcome, not a failure.
      socket.on("error", () => {});
      socket.write(`GET ${path} HTTP/1.1\r\nHost: x\r\n\r\n`);
      return socket;
    },
  };
}

/** Polls until check() is true or ms pass; returns check()'s last result. */
export async function within(ms: number, check: () => boolean): Promise<boolean> {
  const deadline = Date.now() + ms;
  while (!check() && Date.now() < deadline) await Bun.sleep(50);
  return check();
}
