// A broadcast set of streams. Each event is encoded once, with the id
// `<epoch>-<seq>`, and the same bytes are written to every client. With replay
// on, a ring keeps the latest frames, so a client that reconnects with
// Last-Event-ID gets exactly what it missed. The epoch is random per channel,
// so an id from another process or an earlier channel replays the whole ring
// rather than the wrong events.

import { checkCount, checkObject, encodeEvent } from "./encode.ts";
import {
  checkTarget,
  type EventMap,
  openPipe,
  type Pipe,
  type ServerLike,
  type StreamOptions,
  streamSettings,
  toHeaders,
} from "./stream.ts";

export interface ChannelOptions extends Omit<StreamOptions, "headers"> {
  /** Events kept for clients that reconnect with Last-Event-ID; 0 (default) disables. */
  replay?: number;
  /** Called in a microtask when the last client leaves an open channel. */
  onEmpty?: () => void;
}

export interface Channel<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  /** Open streams in this channel. */
  readonly clients: number;
  readonly closed: boolean;
  /** Opens a stream for this request, replaying what it missed. 204 once the channel is closed. */
  connect(request: Request, server: ServerLike, options?: { headers?: Bun.HeadersInit }): Response;
  /** Sends an event to every client. Throws once the channel is closed. */
  send<K extends keyof E & string>(event: K, data: E[K], options?: { retry?: number }): void;
  /** Closes every stream and drops the replay ring. Idempotent. */
  close(): void;
}

const lastEventId = /^([0-9a-z]{8})-(0|[1-9][0-9]*)$/;
const base36 = "0123456789abcdefghijklmnopqrstuvwxyz";

export function createChannel<E extends EventMap<E> = Record<string, unknown>>(
  options: ChannelOptions = {},
): Channel<E> {
  const settings = streamSettings(options);
  const { replay = 0, onEmpty } = options;
  checkCount("replay", replay);
  if (onEmpty !== undefined && typeof onEmpty !== "function") {
    throw new TypeError("onEmpty must be a function");
  }

  // One character per random byte, so the epoch is always 8 long.
  const epoch = Array.from(crypto.getRandomValues(new Uint8Array(8)), (b) => base36[b % 36]).join(
    "",
  );
  const pipes = new Set<Pipe>();
  // Event seq lives at ring[seq % replay]; the ring grows only as events arrive.
  const ring: Uint8Array[] = [];
  let nextSeq = 0;
  let closed = false;
  let emptyCheckPending = false;

  // Runs when a stream closes, including during openPipe for a request that is
  // already aborted. onEmpty is deferred so no user code runs inside send,
  // connect or close.
  function leave(pipe: Pipe): void {
    pipes.delete(pipe);
    if (!onEmpty || emptyCheckPending) return;
    emptyCheckPending = true;
    queueMicrotask(() => {
      emptyCheckPending = false;
      if (!closed && pipes.size === 0) onEmpty();
    });
  }

  // The first seq a client that last saw `id` has not seen. Another epoch has
  // seen none of the ring; an id we cannot parse gets nothing.
  function resumeFrom(id: string | null): number {
    const match = id === null ? null : lastEventId.exec(id);
    if (!match) return nextSeq;
    const oldest = nextSeq - Math.min(nextSeq, replay);
    return match[1] === epoch ? Math.max(oldest, Number(match[2]) + 1) : oldest;
  }

  return {
    get clients() {
      return pipes.size;
    },
    get closed() {
      return closed;
    },
    connect(request, server, connectOptions = {}) {
      checkTarget(request, server);
      checkObject("options", connectOptions);
      const headers = toHeaders(connectOptions.headers);
      if (closed) return new Response(null, { status: 204 });

      const pipe = openPipe(request, server, settings, headers, leave);
      // Synchronous, so no live event can come between the replayed ones.
      for (let seq = resumeFrom(request.headers.get("Last-Event-ID")); seq < nextSeq; seq++) {
        pipe.replay(ring[seq % replay]!);
      }
      if (!pipe.closed) pipes.add(pipe);
      return pipe.response;
    },
    send(event, data, sendOptions = {}) {
      checkObject("options", sendOptions);
      const frame = encodeEvent(event, data, {
        id: `${epoch}-${nextSeq}`,
        retry: sendOptions.retry,
      });
      if (closed) throw new Error("channel is closed");
      if (replay > 0) ring[nextSeq % replay] = frame;
      nextSeq++;
      // A stream cut off here removes itself; deleting from a Set while
      // iterating it is safe.
      for (const pipe of pipes) pipe.write(frame);
    },
    close,
    [Symbol.dispose]: close,
  };

  function close(): void {
    if (closed) return;
    closed = true;
    ring.length = 0;
    for (const pipe of pipes) pipe.close("closed");
  }
}
