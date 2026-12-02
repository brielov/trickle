// One SSE response to one client. The stream owns the ReadableStream that Bun
// pulls from, keeps the request alive past Bun's idle timeout (and with a
// heartbeat where that cannot be turned off), and funnels every way a stream can
// end (the client leaves, stops reading, or the app closes it) through a single
// close, so cleanup happens exactly once.

import {
  checkCount,
  checkObject,
  encodeComment,
  encodeEvent,
  encodeRetry,
  opener,
  type SendOptions,
} from "./encode.ts";

/** The parts of a Bun server trickle uses. A real `Bun.Server` satisfies it. */
export interface ServerLike {
  timeout(request: Request, seconds: number): void;
}

/** Event name → payload type. Payloads are checked by JSON.stringify when sent. */
export type EventMap<E> = { [K in keyof E]: unknown };

/** Why a stream closed: the client went away, stopped reading, or the app closed it. */
export type CloseReason = "client" | "slow" | "closed";

export interface StreamOptions {
  /** Reconnection delay in ms, sent once as the opening frame. */
  retry?: number;
  /** Milliseconds between keep-alive comments; 0 disables them. Default 5000. */
  heartbeat?: number;
  /** Bytes queued for this client before it is cut off as "slow". Default 1 MiB. */
  maxBuffered?: number;
  /** Extra response headers. The four SSE headers trickle sets always win. */
  headers?: Bun.HeadersInit;
}

export interface SSEStream<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  readonly response: Response;
  readonly closed: boolean;
  /** Aborts once, when the stream closes; `signal.reason` is a CloseReason. */
  readonly signal: AbortSignal;
  /** Sends an event. Returns false, writing nothing, once closed or if this write cut it off. */
  send<K extends keyof E & string>(event: K, data: E[K], options?: SendOptions): boolean;
  /** Sends a comment line, which clients ignore. Returns false like send. */
  comment(text?: string): boolean;
  /** Ends the response gracefully. Idempotent. */
  close(): void;
}

// Seconds a closed stream may take to drain before Bun drops the socket. A
// reading client finishes well within it; a stalled one would otherwise hold
// its connection forever, because createStream turned the idle timeout off.
const drainSeconds = 5;

// setInterval runs a longer delay after 1 ms instead.
const maxDelay = 2 ** 31 - 1;

export function createStream<E extends EventMap<E> = Record<string, unknown>>(
  request: Request,
  server: ServerLike,
  options: StreamOptions = {},
): SSEStream<E> {
  checkTarget(request, server);
  const settings = streamSettings(options);
  const pipe = openPipe(request, server, settings, toHeaders(options.headers));
  return {
    response: pipe.response,
    get closed() {
      return pipe.closed;
    },
    signal: pipe.signal,
    send: (event, data, sendOptions) => pipe.write(encodeEvent(event, data, sendOptions)),
    comment: (text) => pipe.write(encodeComment(text)),
    close: () => pipe.close("closed"),
    [Symbol.dispose]: () => pipe.close("closed"),
  };
}

// What follows is internal: channel.ts opens its streams through it, and
// index.ts does not export it.

/** Stream options, validated once. A channel shares one for all its streams. */
export interface Settings {
  /** The frame every stream opens with: the retry frame, or an empty comment. */
  first: Uint8Array;
  heartbeat: number;
  maxBuffered: number;
}

/** One stream's byte pipe. `write` enforces maxBuffered; `replay` is exempt. */
export interface Pipe {
  readonly response: Response;
  readonly signal: AbortSignal;
  readonly closed: boolean;
  write(chunk: Uint8Array): boolean;
  replay(chunk: Uint8Array): void;
  close(reason: CloseReason): void;
}

export function checkTarget(request: Request, server: ServerLike): void {
  if (!(request instanceof Request)) throw new TypeError("request must be a Request");
  if (typeof server?.timeout !== "function") throw new TypeError("server must be a Bun server");
}

/** Bun's own error for bad headers says only "Type error". */
export function toHeaders(init: Bun.HeadersInit | undefined): Headers {
  try {
    return new Headers(init);
  } catch (cause) {
    throw new TypeError("headers must be a HeadersInit", { cause });
  }
}

export function streamSettings(options: Omit<StreamOptions, "headers">): Settings {
  checkObject("options", options);
  const { retry, heartbeat = 5000, maxBuffered = 1 << 20 } = options;
  checkCount("heartbeat", heartbeat);
  if (heartbeat > maxDelay) throw new RangeError(`heartbeat must be at most ${maxDelay} ms`);
  checkCount("maxBuffered", maxBuffered);
  // Bun sends the headers with the first body write, so the stream opens with a frame.
  const first = retry === undefined ? opener : encodeRetry(retry);
  return { first, heartbeat, maxBuffered };
}

/**
 * Opens the stream for one request. Arguments are already validated. onClose
 * runs once, when the stream closes for any reason, even during this call for
 * a request that is already aborted.
 */
export function openPipe(
  request: Request,
  server: ServerLike,
  { first, heartbeat, maxBuffered }: Settings,
  headers: Headers,
  onClose?: (pipe: Pipe) => void,
): Pipe {
  headers.set("Content-Type", "text/event-stream; charset=utf-8");
  headers.set("Cache-Control", "no-cache, no-transform");
  headers.set("X-Accel-Buffering", "no");
  headers.set("Connection", "keep-alive");

  server.timeout(request, 0);

  const aborter = new AbortController();
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>(
    {
      start(c) {
        controller = c;
        c.enqueue(first);
      },
      cancel: () => close("client"),
    },
    // Bun reserves native memory in proportion to highWaterMark (about 6 KB per
    // idle client at 1 MiB; docs/perf-log.md), so the mark is 0 and write()
    // compares the queue against maxBuffered itself.
    new ByteLengthQueuingStrategy({ highWaterMark: 0 }),
  );

  const onAbort = () => close("client");
  let ticker: Timer | undefined;
  // Replayed bytes still queued, which the slow check forgives.
  let credit = 0;

  // A slow client gets its queue discarded and its socket dropped within about
  // a second; a graceful close leaves the queue to drain for drainSeconds.
  // Neither close() nor error() alone frees a socket that stopped reading:
  // only the idle timeout, re-armed here, does. error() takes no reason: Bun
  // prints any other value for a body that fails before its first read.
  function close(reason: CloseReason): void {
    if (aborter.signal.aborted) return;
    clearInterval(ticker);
    request.signal.removeEventListener("abort", onAbort);
    aborter.abort(reason);
    try {
      if (reason === "slow") server.timeout(request, 1);
      else if (reason === "closed") server.timeout(request, drainSeconds);
    } finally {
      try {
        if (reason === "slow") controller.error();
        else controller.close();
      } catch {
        // Already cancelled by the client: the end close wants.
      }
      onClose?.(pipe);
    }
  }

  // With a highWaterMark of 0, -desiredSize is the bytes queued. Replayed bytes
  // leave the queue first, so once fewer bytes than the credit are queued, the
  // credit shrinks to match. The check comes before the enqueue, so one chunk of
  // any size is accepted while the queue is within maxBuffered. desiredSize is
  // null only after the stream ends, and by then the early return was taken.
  function write(chunk: Uint8Array): boolean {
    if (aborter.signal.aborted) return false;
    const queued = -controller.desiredSize!;
    credit = Math.min(credit, queued);
    if (queued - credit > maxBuffered) {
      close("slow");
      return false;
    }
    return enqueue(chunk);
  }

  function enqueue(chunk: Uint8Array): boolean {
    try {
      controller.enqueue(chunk);
      return true;
    } catch {
      // Bun tore the stream down without telling us through cancel().
      close("client");
      return false;
    }
  }

  const pipe: Pipe = {
    response: new Response(body, { headers }),
    signal: aborter.signal,
    get closed() {
      return aborter.signal.aborted;
    },
    write,
    replay(chunk) {
      if (!aborter.signal.aborted && enqueue(chunk)) credit += chunk.byteLength;
    },
    close,
  };

  if (request.signal.aborted) close("client");
  else {
    request.signal.addEventListener("abort", onAbort, { once: true });
    if (heartbeat > 0) ticker = setInterval(() => write(opener), heartbeat).unref();
  }
  return pipe;
}
