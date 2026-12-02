# trickle

Small, Bun-first Server-Sent Events. A stream pushes events to one client; a
channel broadcasts to many, and replays what a reconnecting client missed.
Every frame follows the WHATWG event-stream format exactly, streams stay open
past `Bun.serve`'s idle timeout, and a client that stops reading is cut off
before it can hold your memory.

## Install

trickle is not published to npm. Install it from GitHub and pin a tag:

```sh
bun add github:brielov/trickle#v0.1.0
```

> Requires Bun 1.4 or newer. There is no Node fallback, by design.

## Usage

```ts
import { createStream } from "trickle";

Bun.serve({
  routes: {
    "/progress": (req, server) => {
      const stream = createStream(req, server);

      void (async () => {
        for (let pct = 10; pct <= 100; pct += 10) {
          if (!stream.send("progress", { pct })) return; // the client left
          await Bun.sleep(100);
        }
        stream.close();
      })();

      return stream.response;
    },
  },
});
```

In the browser:

```js
const events = new EventSource("/progress");
events.addEventListener("progress", (e) => console.log(JSON.parse(e.data)));
```

Always return `stream.response` from the handler. A stream whose response is
never returned stays open until you close it.

## API

### `createStream(request, server, options?)`

Calls `server.timeout(request, 0)` so Bun does not drop the quiet stream, and
writes a heartbeat comment every 5 seconds, which keeps it open where that call
does nothing: on a `unix:` listener, or when a router passes `new Request(req)`
instead of the original. Returns a handle:

| Member                        | Description                                                                                                                                                                                                 |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `response`                    | The `Response` to return from the handler.                                                                                                                                                                  |
| `send(event, data, options?)` | Sends an event. Returns `false`, writing nothing, once closed or when this write cut off a slow client.                                                                                                     |
| `comment(text?)`              | Sends a comment line, which clients ignore. Returns `false` like `send`.                                                                                                                                    |
| `close()`                     | Ends the response gracefully and aborts `signal` with `"closed"`. Idempotent. Also `using` disposal.                                                                                                        |
| `closed`                      | Whether the stream has closed.                                                                                                                                                                              |
| `signal`                      | Aborts once on close. `signal.reason` is `"closed"` after `close()`, `"slow"` when the client was cut off, otherwise `"client"`: the connection ended (the client left, or `server.stop(true)` dropped it). |

| Option        | Description                                                                                                                                                                                                  |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `retry`       | Reconnection delay in ms, sent once at the start of the stream.                                                                                                                                              |
| `heartbeat`   | Milliseconds between keep-alive comments. Default 5000; `0` turns them off, and then a quiet stream on a `unix:` listener or behind `new Request(req)` is dropped by Bun's idle timeout (reason `"client"`). |
| `maxBuffered` | Bytes queued for this client before it is cut off as `"slow"`. Default 1 MiB.                                                                                                                                |
| `headers`     | Extra response headers. trickle's SSE headers always take priority.                                                                                                                                          |

`send` options are `id` (the client's `Last-Event-ID`) and `retry`.

Invalid arguments throw before anything is written, even on a closed stream:

- `TypeError`: an empty event name; CR, LF or NUL in an event name or id; a
  payload `JSON.stringify` cannot encode; an event name, id or comment that is
  not a string; a `retry`, `heartbeat` or `maxBuffered` that is not a number;
  `headers` that `new Headers` rejects; a missing request or server, or options
  that are not an object.
- `RangeError`: a `retry`, `heartbeat` or `maxBuffered` that is not a
  non-negative safe integer, or a `heartbeat` above 2147483647 ms.

### Slow clients

Bytes the client has not read yet wait in the stream's queue. When more than
`maxBuffered` bytes are waiting, the next `send` or `comment` cuts the client
off: it returns `false`, `signal.reason` becomes `"slow"`, the queue is dropped,
and the connection is reset. One event larger than `maxBuffered` still goes
through if the queue is at or under the limit when it is sent. The opening
frame counts too, until Bun sends it, so a `maxBuffered` smaller than that
frame (3 bytes, or the `retry` frame if set) cuts off any stream that sends
before returning its response.

The socket of a client that stopped reading is released within a few seconds
on TCP. On a `unix:` listener or behind `new Request(req)`, Bun's `idleTimeout`
releases it instead, after about 12 s by default, and Bun logs `Bun.serve()
timed out a request` when it does. That warning is expected: keep the default
`idleTimeout`. With `idleTimeout: 0` there, the socket is never released.

A stream that sends nothing but heartbeats takes months to fill its queue, so
`maxBuffered` protects busy streams, not quiet ones.

### Typed events

```ts
type Events = { progress: { pct: number }; done: string };
const stream = createStream<Events>(req, server);
stream.send("progress", { pct: 50 }); // checked against Events["progress"]
```

### `createChannel(options?)`

A channel broadcasts to every stream connected to it. Each event is encoded
once and the same bytes go to every client. Use one channel per topic.

```ts
import { createChannel } from "trickle";

const dashboard = createChannel<{ update: { count: number } }>();

Bun.serve({
  routes: {
    "/dashboard": (req, server) => dashboard.connect(req, server),
  },
});

dashboard.send("update", { count: 42 });
```

| Member                               | Description                                                                                                                                               |
| ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connect(request, server, options?)` | Opens a stream for this request and returns its `Response`. `options.headers` adds headers.                                                               |
| `send(event, data, options?)`        | Sends to every client and returns nothing. The channel sets each event's id, so `options` takes only `retry`, the reconnection delay. Throws once closed. |
| `close()`                            | Closes every stream and drops the replay buffer. Idempotent. Also `using` disposal.                                                                       |
| `clients`                            | Open streams.                                                                                                                                             |
| `closed`                             | Whether the channel has closed.                                                                                                                           |

Options are those of `createStream` except `headers`, which belong to `connect`, plus:

| Option    | Description                                                                                                                                                                                  |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `replay`  | Events kept for clients that reconnect. Default `0` (off).                                                                                                                                   |
| `onEmpty` | Called in a microtask after the last client leaves, while the channel is open. Not called on `close()`. An error it throws is not caught, so it reaches the process like any uncaught error. |

Every client of a channel has its own `maxBuffered` limit: a client that stops
reading is cut off and leaves the channel, and the others never wait for it.
Once closed, `connect` answers `204 No Content`, which tells `EventSource` to
stop reconnecting, and `send` throws `Error("channel is closed")` after
checking its arguments. Invalid options throw from `createChannel`, as for
`createStream`; `replay` must be a non-negative safe integer and `onEmpty` a
function. Options trickle does not know, such as a misspelt `replay`, are
ignored, as are `id` in `send` and `headers` in `createChannel`; TypeScript
flags all three.

### Replay

Each event gets an id of the form `<epoch>-<seq>`. The epoch is random per
channel, so ids from an earlier process or channel never match. When a client
reconnects, `EventSource` sends the last id it saw as `Last-Event-ID`, and the
channel replays:

- the events after that id, if this channel sent it and still holds them;
- every event it holds, if the id came from another channel or process;
- nothing, if the header is missing or not a trickle id.

A client away longer than `replay` events covers misses the ones in between,
without a signal. Size `replay` to the longest outage you expect, or refetch
state when the client's `EventSource` fires `open`.

### Sizing `maxBuffered`

Everything sent in one synchronous run of your code is queued before any of it
is written, so a burst must fit under `maxBuffered` or healthy clients are cut
off with it. The default 1 MiB holds about 7,000 events of 150 bytes.

The worst case for memory is every client full at once:

- `createStream`: each stream encodes its own events, so N slow clients can hold
  N × `maxBuffered` (10,000 × 1 MiB is 10 GB). Lower `maxBuffered` when you
  expect many streams and no bursts.
- `createChannel`: every client queues the same encoded bytes, so the payload is
  held once, plus up to about 40 bytes per queued event per client.
- A mass reconnect to a replay channel: C clients each replaying R events queue
  R × C of those records (10,000 × 1,000 is up to about 400 MB). Replay is
  exempt from `maxBuffered`, so size `replay` with this in mind.

### Behind a proxy

trickle sends `X-Accel-Buffering: no` and a heartbeat every 5 seconds, which
covers the usual proxies:

- **nginx** stops buffering on that header. Before nginx 1.29.7, set
  `proxy_http_version 1.1;`. Keep `proxy_read_timeout` (60 s by default) above
  the heartbeat.
- **Caddy** flushes `text/event-stream` responses as they are written.
- **Cloudflare** ends a response that sends nothing for its proxy read timeout
  (125 s by default); the heartbeat keeps it busy.

With `heartbeat: 0`, keep every timeout on the way above your quietest gap.

### One channel per user

Create a channel when a user first connects and drop it some time after their
last tab closes, so a short outage keeps its replay:

```ts
import { type Channel, createChannel } from "trickle";

type Notifications = { notice: { text: string } };
const channels = new Map<string, Channel<Notifications>>();
const timers = new Map<string, Timer>();
const grace = 30_000;

function channelFor(user: string): Channel<Notifications> {
  clearTimeout(timers.get(user)); // reconnecting within the grace keeps the channel
  timers.delete(user);
  const existing = channels.get(user);
  if (existing) return existing;

  const channel = createChannel<Notifications>({
    replay: 50,
    onEmpty() {
      clearTimeout(timers.get(user));
      const timer = setTimeout(() => {
        timers.delete(user);
        if (channel.clients > 0) return;
        channel.close();
        channels.delete(user);
      }, grace);
      timers.set(user, timer);
    },
  });
  channels.set(user, channel);
  return channel;
}

const server = Bun.serve({
  routes: {
    "/notifications": (req, server) => channelFor(userOf(req)).connect(req, server),
  },
});

// Sending never creates a channel: a user with no tab open gets nothing.
function notify(user: string, text: string) {
  channels.get(user)?.send("notice", { text });
}
```

`userOf` is your authentication.

### Shutting down

`server.stop()` waits for open requests, and an SSE request stays open until
its stream closes. Stop accepting first, then close the channels, then wait:

```ts
async function shutdown() {
  const stopped = server.stop();
  for (const channel of channels.values()) channel.close();
  await stopped;
}
```

Each closed stream lets its client read what is queued. A client that has
stopped reading is dropped within about 10 seconds on TCP; on `unix:` or behind
`new Request(req)`, Bun's `idleTimeout` drops it (see Slow clients), and with
`idleTimeout: 0` there, `await stopped` never resolves. Streams from
`createStream` are yours to close the same way, or use `server.stop(true)`.

## Wire format

- A string payload is sent as-is; anything else goes through `JSON.stringify`.
- A payload is split into one `data:` line per line, so clients receive its
  line endings (`\r\n`, `\r`, `\n`) as `\n`.
- Strings are encoded as UTF-8; lone surrogates become U+FFFD.
- Every stream starts with a frame written at once, so headers reach the client
  without waiting for the first event: the `retry` frame if that option is set,
  otherwise an empty comment (`:`).

## License

MIT
