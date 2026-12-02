# trickle

Small, Bun-first Server-Sent Events. A stream pushes events to one client;
every frame it writes follows the WHATWG event-stream format exactly, the
stream stays open past `Bun.serve`'s idle timeout, and a client that stops
reading is cut off before it can hold your memory.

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
