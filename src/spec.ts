// Reference parser for the event-stream format, transcribed from WHATWG HTML
// §9.2.6 "Interpreting an event stream". Test-only: it is the oracle the
// encoder is checked against, so it follows the spec's steps literally rather
// than mirroring how trickle writes frames.

export interface SpecEvent {
  type: string;
  data: string;
  lastEventId: string;
}

export interface SpecResult {
  events: SpecEvent[];
  /** Every accepted retry value, in stream order. */
  retries: number[];
}

export function parse(bytes: Uint8Array): SpecResult {
  // Decoding with "UTF-8 decode" strips one leading BOM.
  const text = new TextDecoder("utf-8").decode(bytes);

  const events: SpecEvent[] = [];
  const retries: number[] = [];
  let data = "";
  let type = "";
  let lastEventId = "";

  // A line ends at CRLF, LF or CR. Whatever follows the last line ending is an
  // incomplete line, and pending data is discarded at end of stream.
  const lines = text.split(/\r\n|\r|\n/);
  lines.pop();

  for (const line of lines) {
    if (line === "") {
      // Dispatch. The last event ID buffer is not reset between events.
      if (data === "") {
        type = "";
        continue;
      }
      if (data.endsWith("\n")) data = data.slice(0, -1);
      events.push({ type: type || "message", data, lastEventId });
      data = "";
      type = "";
      continue;
    }
    if (line.startsWith(":")) continue;

    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);

    switch (field) {
      case "event":
        type = value;
        break;
      case "data":
        data += value + "\n";
        break;
      case "id":
        if (!value.includes("\0")) lastEventId = value;
        break;
      case "retry":
        if (/^[0-9]+$/.test(value)) retries.push(Number(value));
        break;
    }
  }

  return { events, retries };
}
