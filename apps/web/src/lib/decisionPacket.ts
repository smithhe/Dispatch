/** `1. ` or `1) `, at the start of a line or straight after punctuation. */
const INLINE_MARKER = /(^|[.:;,?!)\]*_…–—-]\s+)(\d{1,2})[.)]\s+(?=\S)/g;

/** Lines that already carry their own Markdown block structure. */
const BLOCK_LINE = /^(\s{2,}|\t|\s*([-*+>#|]\s|\|))/;

/** Index just past the code span opening at `start`, or -1 if it never closes. */
function codeSpanEnd(text: string, start: number, fenceLength: number): number {
  for (let i = start + fenceLength; i < text.length; ) {
    const run = backtickRun(text, i);
    if (run === fenceLength) return i + run;
    i += run || 1;
  }
  return -1;
}

function backtickRun(text: string, start: number): number {
  let end = start;
  while (text[end] === "`") end += 1;
  return end - start;
}

/** Index just past the quoted link title opening at `start`, or -1. */
function quotedTitleEnd(text: string, start: number): number {
  for (let i = start + 1; i < text.length; i += 1) {
    if (text[i] === "\\") i += 1;
    else if (text[i] === text[start]) return i + 1;
  }
  return -1;
}

/** Index just past the bracket matching the one at `start`, or -1. */
function bracketEnd(text: string, start: number): number {
  const open = text[start]!;
  const close = open === "[" ? "]" : ")";
  let depth = 0;
  for (let i = start; i < text.length; ) {
    const char = text[i]!;
    if (char === "\\") {
      i += 2;
      continue;
    }
    if (open === "[" && char === "`") {
      const run = backtickRun(text, i);
      const end = codeSpanEnd(text, i, run);
      i = end === -1 ? i + run : end;
      continue;
    }
    // A quoted link title may hold unbalanced parentheses.
    if (open === "(" && /["']/.test(char) && /\s/.test(text[i - 1]!)) {
      const end = quotedTitleEnd(text, i);
      i = end === -1 ? i + 1 : end;
      continue;
    }
    if (char === open) depth += 1;
    if (char === close) depth -= 1;
    i += 1;
    if (depth === 0) return i;
  }
  return -1;
}

/** What follows the label of a link reference definition, up to its line end. */
const DEFINITION_REST =
  /:\s*(?:<[^<>\r\n]*>|[^\s<]\S*)(?:\s+(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\((?:\\.|[^()\\])*\)))?[^\S\r\n]*(?=\r?\n|$)/y;

/**
 * Index just past the link at `start`, or -1 if its bracket never closes.
 * Covers `[...](...)`, `[...][...]`, `[...]: url "title"` definitions, and
 * plain `[...]`, which may be a shortcut reference defined elsewhere.
 */
function linkEnd(text: string, start: number): number {
  const labelEnd = bracketEnd(text, start);
  if (labelEnd === -1) return -1;
  if (/[([]/.test(text[labelEnd] ?? "")) {
    const targetEnd = bracketEnd(text, labelEnd);
    return targetEnd === -1 ? labelEnd : targetEnd;
  }
  const lineStart = text.lastIndexOf("\n", start) + 1;
  if (/^ {0,3}$/.test(text.slice(lineStart, start))) {
    DEFINITION_REST.lastIndex = labelEnd;
    if (DEFINITION_REST.test(text)) return DEFINITION_REST.lastIndex;
  }
  return labelEnd;
}

/**
 * Blanks out the inside of code spans and links, which must never be split.
 * Length is kept, so offsets still apply to the original. Line breaks inside a
 * span are blanked too, which marks them as unsafe to widen.
 */
function maskInlineSpans(paragraph: string): string {
  let masked = "";
  for (let i = 0; i < paragraph.length; ) {
    const char = paragraph[i]!;
    if (char === "\\") {
      masked += paragraph.slice(i, i + 2);
      i += 2;
      continue;
    }
    const run = backtickRun(paragraph, i);
    const end = run
      ? codeSpanEnd(paragraph, i, run)
      : char === "["
        ? linkEnd(paragraph, i)
        : -1;
    if (end === -1) {
      masked += paragraph.slice(i, i + (run || 1));
      i += run || 1;
      continue;
    }
    // The closing character stays: a marker may directly follow "](url)".
    masked +=
      paragraph.slice(i, end - 1).replace(/[^]/g, "x") +
      paragraph[end - 1]!;
    i = end;
  }
  return masked;
}

/**
 * Agents often write a numbered packet on one line: "Please confirm: 1. Scope.
 * 2. Budget." Markdown only sees a list when each item starts its own line, so
 * this puts them there. A run must count up from 1, and every number must follow
 * punctuation, so prose such as "finish step 1. Then step 2." is left alone.
 */
export function formatDecisionPacket(text: string): string {
  if (/^\s*(```|~~~)/m.test(text)) return text;
  // Inline spans can cross line breaks but not blank lines.
  const masked = text
    .split(/(\r?\n[^\S\r\n]*(?=\r?\n))/)
    .map(maskInlineSpans)
    .join("");
  let offset = 0;
  const rows = text.split(/\r?\n/).map((line) => {
    const end = offset + line.length;
    const row = {
      line,
      masked: masked.slice(offset, end),
      /** A code span or link is still open where this line breaks. */
      breaksSpan: masked[end] === "x",
    };
    offset = end + (text[end] === "\r" ? 2 : 1);
    return row;
  });
  return rows
    .map(({ line, masked: maskedLine, breaksSpan }, index) => {
      if (BLOCK_LINE.test(line)) return line;
      const starts: number[] = [];
      for (const match of maskedLine.matchAll(INLINE_MARKER)) {
        const start = match.index + match[1]!.length;
        if (Number(match[2]) === starts.length + 1) {
          starts.push(start);
        }
      }
      const following = rows.slice(index + 1).find((row) => row.line.trim());
      const continuesBelow = /^\s*2[.)]\s/.test(following?.masked ?? "");
      if (starts.length < 2 && !(starts.length === 1 && continuesBelow)) {
        return line;
      }
      // Once a list is open, a numbered line would end the span and start an item.
      for (let i = index; rows[i]!.breaksSpan; i += 1) {
        if (/^\s*\d+[.)]\s/.test(rows[i + 1]!.line)) return line;
      }
      const lead = line.slice(0, starts[0]).trimEnd();
      const items = starts.map((start, i) =>
        line.slice(start, starts[i + 1]).trimEnd(),
      );
      return `${lead ? `${lead}\n\n` : ""}${items.join("\n")}${
        starts.length > 1 && !breaksSpan && index < rows.length - 1 ? "\n" : ""
      }`;
    })
    .join("\n");
}
