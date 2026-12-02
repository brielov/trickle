// One SSE response to one client. The stream owns the ReadableStream that Bun
// pulls from, keeps the request alive past Bun's idle timeout, and funnels every
// way a stream can end (the client leaves, the app closes it) through a single
// close, so cleanup happens exactly once.

import { encodeComment, encodeEvent, encodeRetry, opener, type SendOptions } from "./encode.ts";

/** The parts of a Bun server trickle uses. A real `Bun.Server` satisfies it. */
export interface ServerLike {
  timeout(request: Request, seconds: number): void;
}

/** Event name → payload type. Payloads are checked by JSON.stringify when sent. */
export type EventMap<E> = { [K in keyof E]: unknown };

/** Why a stream closed: the client went away, or the app closed it. */
export type CloseReason = "client" | "closed";

export interface StreamOptions {
  /** Reconnection delay in ms, sent once as the opening frame. */
  retry?: number;
  /** Extra response headers. The four SSE headers trickle sets always win. */
  headers?: Bun.HeadersInit;
}

export interface SSEStream<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  readonly response: Response;
  readonly closed: boolean;
  /** Aborts once, when the stream closes; `signal.reason` is a CloseReason. */
  readonly signal: AbortSignal;
  /** Sends an event. Returns false, writing nothing, once the stream is closed. */
  send<K extends keyof E & string>(event: K, data: E[K], options?: SendOptions): boolean;
  /** Sends a comment line, which clients ignore. Returns false once closed. */
  comment(text?: string): boolean;
  /** Ends the response gracefully. Idempotent. */
  close(): void;
}

// Seconds a closed stream may take to drain before Bun drops the socket. A
// reading client finishes well within it; a stalled one would otherwise hold
// its connection forever, because createStream turned the idle timeout off.
const drainSeconds = 5;

// Bytes the stream's queue holds before it reports back pressure. M2 makes
// this the maxBuffered option.
const queueBytes = 1 << 20;

export function createStream<E extends EventMap<E> = Record<string, unknown>>(
  request: Request,
  server: ServerLike,
  options: StreamOptions = {},
): SSEStream<E> {
  if (!(request instanceof Request)) throw new TypeError("request must be a Request");
  if (typeof server?.timeout !== "function") throw new TypeError("server must be a Bun server");
  if (typeof options !== "object" || options === null) {
    throw new TypeError("options must be an object");
  }
  // Bun sends the headers with the first body write, so the stream opens with a
  // frame; building it here also validates retry before anything is set up.
  const first = options.retry === undefined ? opener : encodeRetry(options.retry);
  const headers = new Headers(options.headers);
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
    new ByteLengthQueuingStrategy({ highWaterMark: queueBytes }),
  );

  const onAbort = () => close("client");

  function close(reason: CloseReason): void {
    if (aborter.signal.aborted) return;
    request.signal.removeEventListener("abort", onAbort);
    aborter.abort(reason);
    try {
      if (reason === "closed") server.timeout(request, drainSeconds);
    } finally {
      try {
        controller.close();
      } catch {
        // Already cancelled by the client: the end close wants.
      }
    }
  }

  function write(chunk: Uint8Array): boolean {
    if (aborter.signal.aborted) return false;
    try {
      controller.enqueue(chunk);
      return true;
    } catch {
      // Bun tore the stream down without telling us through cancel().
      close("client");
      return false;
    }
  }

  if (request.signal.aborted) close("client");
  else request.signal.addEventListener("abort", onAbort, { once: true });

  return {
    response: new Response(body, { headers }),
    get closed() {
      return aborter.signal.aborted;
    },
    signal: aborter.signal,
    send: (event, data, sendOptions) => write(encodeEvent(event, data, sendOptions)),
    comment: (text) => write(encodeComment(text)),
    close: () => close("closed"),
    [Symbol.dispose]: () => close("closed"),
  };
}
