import { describe, expect, it } from "vitest";
import { createSseParser, type ParsedSseFrame } from "./client";

/** The longest line, and the most data in one frame, that the parser holds on to. */
const LIMIT = 2 * 1024 * 1024;

/** The frames a parser dispatches for these chunks. */
function parse(chunks: readonly string[], { flush = false } = {}) {
  const frames: ParsedSseFrame[] = [];
  const parser = createSseParser((frame) => frames.push(frame));
  for (const chunk of chunks) parser.push(chunk);
  if (flush) parser.flush();
  return frames;
}

const dataOf = (frames: readonly ParsedSseFrame[]) =>
  frames.map((frame) => frame.data);

/** The frames with any long data as its length, so a failure never prints megabytes of it. */
const sized = (frames: readonly ParsedSseFrame[]) =>
  frames.map(({ data, ...rest }) => ({
    ...rest,
    data: data.length > 100 ? data.length : data,
  }));

/** Splits `text` at these ascending offsets. */
function splitAt(text: string, offsets: readonly number[]) {
  return [...offsets, text.length].map((end, index) =>
    text.slice(offsets[index - 1] ?? 0, end),
  );
}

/** A repeatable source of numbers from 0 up to, but not including, 1. */
function createRandom(seed: number) {
  let state = seed;
  return () => {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    return state / 2 ** 32;
  };
}

describe("SSE chunk boundaries", () => {
  // Everything that could be misread when a chunk ends inside it.
  const LINES = [
    ": connected",
    "",
    "event: turn",
    "id: 7",
    'data: {"text":"café 🚀"}',
    "",
    "data: first",
    ": keepalive",
    "data:second",
    "data:",
    "data",
    "data:  indented: yes",
    "",
    "event: no-data",
    "id: 8",
    "",
    "data: last",
    "",
    "",
  ];
  const FRAMES = [
    { event: "turn", id: "7", data: '{"text":"café 🚀"}' },
    { data: "first\nsecond\n\n\n indented: yes" },
    { data: "last" },
  ];
  const TRANSCRIPTS = [
    ["LF", LINES.join("\n")],
    ["CRLF", LINES.join("\r\n")],
    ["CR", LINES.join("\r")],
    [
      "mixed line endings",
      // In this order, no CR is followed by an LF that would make it a CRLF.
      LINES.map((line, index) => line + ["\n", "\r", "\r\n"][index % 3]).join(
        "",
      ),
    ],
  ] as const;

  it.each(TRANSCRIPTS)("reads a whole %s transcript", (_, text) => {
    expect(parse([text], { flush: true })).toEqual(FRAMES);
  });

  it.each(TRANSCRIPTS)("reads %s split in two anywhere", (_, text) => {
    for (let offset = 0; offset <= text.length; offset += 1) {
      const chunks = splitAt(text, [offset]);
      expect(parse(chunks, { flush: true }), JSON.stringify(chunks)).toEqual(
        FRAMES,
      );
    }
  });

  it.each(TRANSCRIPTS)("reads %s one character at a time", (_, text) => {
    expect(parse(text.split(""), { flush: true })).toEqual(FRAMES);
  });

  it.each(TRANSCRIPTS)("reads %s in chunks of any sizes", (_, text) => {
    const random = createRandom(20_261_227);
    for (let round = 0; round < 200; round += 1) {
      const offsets = Array.from({ length: 1 + Math.floor(random() * 8) }, () =>
        Math.floor(random() * (text.length + 1)),
      ).sort((a, b) => a - b);
      const chunks = splitAt(text, offsets);
      expect(parse(chunks, { flush: true }), JSON.stringify(chunks)).toEqual(
        FRAMES,
      );
    }
  });

  it("reads a short CRLF frame split in three anywhere", () => {
    const text = "id: 1\r\ndata: a\r\n\r\ndata: b\r\n\r\n";
    for (let first = 0; first <= text.length; first += 1) {
      for (let second = first; second <= text.length; second += 1) {
        const chunks = splitAt(text, [first, second]);
        expect(parse(chunks, { flush: true }), JSON.stringify(chunks)).toEqual([
          { id: "1", data: "a" },
          { data: "b" },
        ]);
      }
    }
  });
});

describe("SSE line endings", () => {
  it("does not read CRLF as a line and a blank line", () => {
    expect(parse(["data: a\r\ndata: b\r\n\r\n"])).toEqual([{ data: "a\nb" }]);
    expect(parse(["data: a\r", "\ndata: b\r", "\n\r", "\n"])).toEqual([
      { data: "a\nb" },
    ]);
  });

  it("dispatches a frame as soon as its blank line is certain", () => {
    const frames: ParsedSseFrame[] = [];
    const parser = createSseParser((frame) => frames.push(frame));
    parser.push("data: a\n");
    expect(frames).toEqual([]);
    parser.push("\n");
    expect(frames).toEqual([{ data: "a" }]);

    // A carriage return that ends a chunk may be half of a CRLF.
    parser.push("data: b\r\n\r");
    expect(dataOf(frames)).toEqual(["a"]);
    parser.push("\n");
    expect(dataOf(frames)).toEqual(["a", "b"]);
  });
});

describe("SSE fields", () => {
  it("joins data lines with newlines, keeping empty ones", () => {
    expect(parse(["data: a\ndata:\ndata: b\n\n"])).toEqual([
      { data: "a\n\nb" },
    ]);
    expect(parse(["data:\n\n"])).toEqual([{ data: "" }]);
    expect(parse(["data\ndata\n\n"])).toEqual([{ data: "\n" }]);
  });

  it("drops only one space after the first colon", () => {
    expect(
      dataOf(parse(["data:a\n\ndata: a\n\ndata:  a\n\ndata: a: b \n\n"])),
    ).toEqual(["a", "a", " a", "a: b "]);
  });

  it("accepts fields in any order, with the last event and ID winning", () => {
    expect(
      parse(["data: a\nid: 1\nevent: x\nid: 2\ndata: b\nevent: y\n\n"]),
    ).toEqual([{ event: "y", id: "2", data: "a\nb" }]);
  });

  it("ignores unknown fields and names that only resemble known ones", () => {
    expect(
      parse(["retry: 500\nDATA: a\n data: b\ndatas: c\ndata: d\n\n"]),
    ).toEqual([{ data: "d" }]);
  });

  it("never carries an event or ID over to another frame", () => {
    expect(
      parse([
        "event: x\nid: 1\ndata: a\n\ndata: b\n\nevent: y\nid: 2\n\ndata: c\n\n",
      ]),
    ).toEqual([{ event: "x", id: "1", data: "a" }, { data: "b" }, { data: "c" }]);
  });
});

describe("SSE comments and keepalives", () => {
  it("dispatches nothing for comments and blank lines", () => {
    expect(
      parse([":\n\n", ": keepalive\n\n", "\n\n\n", ":data: a\n\n"], {
        flush: true,
      }),
    ).toEqual([]);
  });

  it("leaves a frame whole when a keepalive arrives inside it", () => {
    expect(
      parse(["event: x\n: keepalive\ndata: a\n", ":\n", "data: b\n\n"]),
    ).toEqual([{ event: "x", data: "a\nb" }]);
  });
});

describe("SSE size limit", () => {
  const AFTER = "data: after\n\n";
  const LONGEST_LINE = `data:${"x".repeat(LIMIT - "data:".length)}`;
  const LONGEST_DATA = LIMIT - "data:".length;

  it("keeps a line of exactly the limit and drops a longer one", () => {
    expect(sized(parse([`${LONGEST_LINE}\n\n${AFTER}`]))).toEqual([
      { data: LONGEST_DATA },
      { data: "after" },
    ]);
    expect(sized(parse([`${LONGEST_LINE}x\n\n${AFTER}`]))).toEqual([
      { data: "after" },
    ]);
  });

  it.each([
    ["LF", ["\n", "\n"]],
    ["CR", ["\r", "\r"]],
    ["CRLF", ["\r\n", "\r\n"]],
    ["CRLF, itself split,", ["\r", "\n", "\r", "\n"]],
  ])("does so too when the %s comes in a later chunk", (_, endings) => {
    // The line may arrive whole or in two.
    for (const offset of [0, "data:".length, LIMIT / 2, LIMIT - 1]) {
      const read = (line: string) =>
        sized(parse([...splitAt(line, [offset]), ...endings, AFTER]));
      expect(read(LONGEST_LINE), `split at ${offset}`).toEqual([
        { data: LONGEST_DATA },
        { data: "after" },
      ]);
      expect(read(`${LONGEST_LINE}x`), `split at ${offset}`).toEqual([
        { data: "after" },
      ]);
    }
  });

  it("limits the data of a whole frame, however many lines it spans", () => {
    const half = "x".repeat(LIMIT / 2 - 1);
    expect(
      sized(parse([`data: ${half}\ndata: ${half}\n\n${AFTER}`])),
    ).toEqual([{ data: LIMIT - 1 }, { data: "after" }]);
    expect(
      sized(parse([`data: ${half}\ndata: ${half}x\n\n${AFTER}`])),
    ).toEqual([{ data: "after" }]);
  });

  it("drops the rest of a frame whose lines add up to too much", () => {
    // No line is too long by itself, so only the blank line may end the frame.
    const half = `data: ${"x".repeat(LIMIT / 2)}\n`;
    for (const chunks of [
      [`${half}${half}data: same frame\n\n${AFTER}`],
      [half, half, "data: same frame\n", "\n", AFTER],
      [half, half, half, "id: 1\n", ":\n", "data: same frame\n", "\n", AFTER],
    ]) {
      expect(sized(parse(chunks))).toEqual([{ data: "after" }]);
    }
  });

  it.each([
    ["LF", "\n"],
    ["CRLF", "\r\n"],
    ["CR", "\r"],
  ])("drops all of an oversized %s frame wherever it is split", (_, eol) => {
    const head = ["event: big", "id: 1", "data: before", "data: "].join(eol);
    const oversized = "x".repeat(LIMIT);
    const text = [
      head + oversized,
      "data: same frame",
      "",
      "data: after",
      "",
      "",
    ].join(eol);
    const lineEnd = head.length + oversized.length;
    const offsets = [
      head.length,
      head.length + 1,
      lineEnd - 1,
      lineEnd,
      lineEnd + 1,
      lineEnd + eol.length,
      lineEnd + eol.length + 1,
    ];
    for (const offset of offsets) {
      expect(
        sized(parse(splitAt(text, [offset]), { flush: true })),
        `split at ${offset}`,
      ).toEqual([{ data: "after" }]);
    }
    const characters = text.slice(lineEnd).split("");
    expect(
      sized(parse([text.slice(0, lineEnd), ...characters], { flush: true })),
    ).toEqual([{ data: "after" }]);
  });

  it("drops a line that only grows too long over many chunks", () => {
    const part = "x".repeat(LIMIT / 4);
    expect(
      sized(parse(["data: ", part, part, part, part, part, "\n", "\n", AFTER])),
    ).toEqual([{ data: "after" }]);
  });

  it("counts each frame on its own", () => {
    const part = `data: ${"x".repeat(LIMIT / 2)}\n\n`;
    expect(sized(parse([part, part, part, part + part]))).toEqual(
      Array.from({ length: 5 }, () => ({ data: LIMIT / 2 })),
    );
  });
});

describe("the end of an SSE stream", () => {
  it.each([
    "data: a",
    "data: a\n",
    "data: a\r\n",
    "data: a\r",
    "event: x\nid: 1\ndata: a\n: keepalive\n",
  ])("discards the unfinished frame %j", (text) => {
    expect(parse([text], { flush: true })).toEqual([]);
  });

  it("dispatches a frame whose blank line ended in the last character", () => {
    expect(parse(["data: a\r\r"])).toEqual([]);
    expect(parse(["data: a\r\r"], { flush: true })).toEqual([{ data: "a" }]);
    expect(parse(["data: a\r\n\r"], { flush: true })).toEqual([{ data: "a" }]);
  });

  it("keeps nothing for the next stream", () => {
    const frames: ParsedSseFrame[] = [];
    const parser = createSseParser((frame) => frames.push(frame));
    const unfinished = [
      "event: old\nid: 1\ndata: old",
      "event: old\nid: 1\ndata: old\n",
      `data: ${"x".repeat(LIMIT)}`,
      `data: ${"x".repeat(LIMIT)}\r`,
    ];
    for (const text of unfinished) {
      parser.push(text);
      parser.flush();
      parser.flush();
      parser.push("data: new\n\n");
      expect(sized(frames.splice(0))).toEqual([{ data: "new" }]);
    }
  });

  it("ignores empty chunks", () => {
    expect(parse(["", "data: a\r", "", "\n", "", "\r\n", ""])).toEqual([
      { data: "a" },
    ]);
  });
});
