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
      const end = text.indexOf(char, i + 1);
      i = end === -1 ? i + 1 : end + 1;
      continue;
    }
    if (char === open) depth += 1;
    if (char === close) depth -= 1;
    i += 1;
    if (depth === 0) return i;
  }
  return -1;
}

/** Index just past the `[...](...)` or `[...][...]` link at `start`, or -1. */
function linkEnd(text: string, start: number): number {
  const labelEnd = bracketEnd(text, start);
  if (labelEnd === -1 || !/[([]/.test(text[labelEnd] ?? "")) return -1;
  return bracketEnd(text, labelEnd);
}

/**
 * Blanks out the inside of code spans and links, which must never be split.
 * Length and line breaks are kept, so offsets still apply to the original.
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
      paragraph.slice(i, end - 1).replace(/[^\r\n]/g, "x") +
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
  const lines = text.split(/\r?\n/);
  // Inline spans can cross line breaks but not blank lines.
  const maskedLines = text
    .split(/(\r?\n[^\S\r\n]*(?=\r?\n))/)
    .map(maskInlineSpans)
    .join("")
    .split(/\r?\n/);
  return lines
    .map((line, index) => {
      if (BLOCK_LINE.test(line)) return line;
      const starts: number[] = [];
      for (const match of maskedLines[index]!.matchAll(INLINE_MARKER)) {
        const start = match.index + match[1]!.length;
        if (Number(match[2]) === starts.length + 1) {
          starts.push(start);
        }
      }
      const following = lines.slice(index + 1).find((l) => l.trim());
      const continuesBelow = /^\s*2[.)]\s/.test(following ?? "");
      if (starts.length < 2 && !(starts.length === 1 && continuesBelow)) {
        return line;
      }
      const lead = line.slice(0, starts[0]).trimEnd();
      const items = starts.map((start, i) =>
        line.slice(start, starts[i + 1]).trimEnd(),
      );
      return `${lead ? `${lead}\n\n` : ""}${items.join("\n")}${
        starts.length > 1 && index < lines.length - 1 ? "\n" : ""
      }`;
    })
    .join("\n");
}
