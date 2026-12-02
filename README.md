# trickle

Small, Bun-first Server-Sent Events. A stream pushes events to one client;
every frame it writes follows the WHATWG event-stream format exactly, and the
stream stays open past `Bun.serve`'s idle timeout.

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
returns a handle:

| Member                        | Description                                                                                                                                                           |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `response`                    | The `Response` to return from the handler.                                                                                                                            |
| `send(event, data, options?)` | Sends an event. Returns `false`, writing nothing, once closed.                                                                                                        |
| `comment(text?)`              | Sends a comment line, which clients ignore. `false` once closed.                                                                                                      |
| `close()`                     | Ends the response gracefully and aborts `signal` with `"closed"`. Idempotent. Also `using` disposal.                                                                  |
| `closed`                      | Whether the stream has closed.                                                                                                                                        |
| `signal`                      | Aborts once on close. `signal.reason` is `"closed"` after `close()`, otherwise `"client"`: the connection ended (the client left, or `server.stop(true)` dropped it). |

| Option    | Description                                                         |
| --------- | ------------------------------------------------------------------- |
| `retry`   | Reconnection delay in ms, sent once at the start of the stream.     |
| `headers` | Extra response headers. trickle's SSE headers always take priority. |

`send` options are `id` (the client's `Last-Event-ID`) and `retry`.

Invalid arguments throw before anything is written, even on a closed stream:

- `TypeError`: an empty event name; CR, LF or NUL in an event name or id; a
  payload `JSON.stringify` cannot encode; an event name, id or comment that is
  not a string; a `retry` that is not a number; `headers` that `new Headers`
  rejects.
- `RangeError`: a `retry` that is not a non-negative safe integer.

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
