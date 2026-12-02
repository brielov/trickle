// Test-only: the three ways Bun can serve a stream, and a client that stops
// reading. On "unix" and "clone" server.timeout(req, 0) does nothing (F2), so
// they show what the heartbeat and the slow-client limit do on their own.

import { type AddressInfo, connect, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import type { ServerLike } from "./stream.ts";

/** A server whose timeouts do nothing, for streams driven in process. */
export const inert: ServerLike = { timeout() {} };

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

export interface Relay {
  /** The relay's address, to give clients instead of the server's. */
  url: URL;
  /** Drops every connection through the relay, as a network failure would. */
  cut(): void;
  close(): void;
}

/** A TCP proxy in front of `target`, for forcing clients to reconnect. */
export async function relay(target: URL): Promise<Relay> {
  const open = new Set<Socket>();
  const proxy = createServer((client) => {
    const upstream = connect(Number(target.port), target.hostname);
    for (const [from, to] of [
      [client, upstream],
      [upstream, client],
    ] as const) {
      open.add(from);
      from.pipe(to);
      // A cut tears both ends down; the resets are the point, not failures.
      from.on("error", () => {});
      from.on("close", () => {
        open.delete(from);
        to.destroy();
      });
    }
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const { port } = proxy.address() as AddressInfo;
  return {
    url: new URL(`http://127.0.0.1:${port}/`),
    cut: () => {
      for (const socket of open) socket.destroy();
    },
    close: () => {
      for (const socket of open) socket.destroy();
      proxy.close();
    },
  };
}
