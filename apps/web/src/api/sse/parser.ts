export interface ParsedSseFrame {
  event?: string;
  id?: string;
  data: string;
}

const MAX_SSE_BUFFER_CHARS = 2 * 1024 * 1024;

/**
 * Incremental Server-Sent Events (SSE) frame parser supporting chunked UTF-8 streams,
 * `\r\n`, `\n`, and standalone `\r` line endings, multi-line `data:` fields, `:` keepalive
 * comments, bounded buffer growth, and WHATWG-compliant EOF handling (unterminated frames
 * without a trailing blank line are discarded).
 */
export function createSseParser(onFrame: (frame: ParsedSseFrame) => void) {
  let buffer = "";
  let currentEvent: string | undefined;
  let currentId: string | undefined;
  let dataLines: string[] = [];
  let dataChars = 0;
  let droppingOversizedFrame = false;
  let droppingOversizedLine = false;
  let pendingTrailingCr = false;

  function resetFrame() {
    currentEvent = undefined;
    currentId = undefined;
    dataLines = [];
    dataChars = 0;
    droppingOversizedFrame = false;
  }

  function dispatchFrame() {
    if (droppingOversizedFrame || dataLines.length === 0) {
      resetFrame();
      return;
    }
    const frame: ParsedSseFrame = {
      event: currentEvent,
      id: currentId,
      data: dataLines.join("\n"),
    };
    resetFrame();
    onFrame(frame);
  }

  function processLine(line: string) {
    if (line === "") {
      dispatchFrame();
      return;
    }
    if (droppingOversizedFrame) {
      return;
    }
    if (line.startsWith(":")) {
      return;
    }
    const colonIdx = line.indexOf(":");
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? "" : line.slice(colonIdx + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }
    if (field === "data") {
      dataChars += value.length + 1;
      if (dataChars > MAX_SSE_BUFFER_CHARS) {
        droppingOversizedFrame = true;
        dataLines = [];
        return;
      }
      dataLines.push(value);
    } else if (field === "event") {
      currentEvent = value;
    } else if (field === "id") {
      currentId = value;
    }
  }

  return {
    push(chunk: string) {
      if (!chunk) return;
      let start = 0;

      // Resolve a carry-over trailing `\r` from the previous chunk before scanning new lines.
      if (pendingTrailingCr) {
        pendingTrailingCr = false;
        if (droppingOversizedLine) {
          droppingOversizedLine = false;
          if (chunk[0] === "\n") {
            start = 1;
          }
        } else {
          const line = buffer;
          buffer = "";
          processLine(line);
          if (chunk[0] === "\n") {
            start = 1;
          }
        }
      }

      // Scan and drain complete lines directly from `chunk` so large multi-frame catch-up
      // chunks never trip the single-line buffer cap, while chunk-split oversized lines
      // discard through their true newline without prematurely emitting a blank-line reset.
      for (let i = start; i < chunk.length; i += 1) {
        const ch = chunk[i];
        if (droppingOversizedLine) {
          if (ch === "\n") {
            droppingOversizedLine = false;
            start = i + 1;
          } else if (ch === "\r") {
            if (i === chunk.length - 1) {
              pendingTrailingCr = true;
              start = chunk.length;
              break;
            }
            droppingOversizedLine = false;
            if (chunk[i + 1] === "\n") {
              i += 1;
            }
            start = i + 1;
          }
          continue;
        }

        if (ch === "\n") {
          const seg = chunk.slice(start, i);
          if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
            buffer = "";
            droppingOversizedFrame = true;
          } else {
            const line = buffer ? buffer + seg : seg;
            buffer = "";
            processLine(line);
          }
          start = i + 1;
        } else if (ch === "\r") {
          if (i === chunk.length - 1) {
            const seg = chunk.slice(start, i);
            if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
              buffer = "";
              droppingOversizedFrame = true;
              droppingOversizedLine = true;
            } else {
              buffer = buffer ? buffer + seg : seg;
            }
            pendingTrailingCr = true;
            start = chunk.length;
            break;
          }
          const seg = chunk.slice(start, i);
          if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
            buffer = "";
            droppingOversizedFrame = true;
          } else {
            const line = buffer ? buffer + seg : seg;
            buffer = "";
            processLine(line);
          }
          if (chunk[i + 1] === "\n") {
            i += 1;
          }
          start = i + 1;
        }
      }

      const remainder = chunk.slice(start);
      if (!droppingOversizedLine && remainder.length > 0) {
        if (buffer.length + remainder.length > MAX_SSE_BUFFER_CHARS) {
          buffer = "";
          droppingOversizedFrame = true;
          droppingOversizedLine = true;
        } else {
          buffer += remainder;
        }
      }
    },
    /**
     * Finalizes EOF cleanly per WHATWG SSE semantics: if a trailing `\r` completed a
     * blank-line delimiter, process it; discard any unterminated partial frame.
     */
    flush() {
      if (pendingTrailingCr && !droppingOversizedLine && buffer === "") {
        processLine("");
      }
      buffer = "";
      pendingTrailingCr = false;
      droppingOversizedLine = false;
      resetFrame();
    },
  };
}
