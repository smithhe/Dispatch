/** `1. ` or `1) `, at the start of a line or straight after punctuation. */
const INLINE_MARKER = /(^|[.:;,?!)\]*_…–—-]\s+)(\d{1,2})[.)]\s+(?=\S)/g;

/** Lines that already carry their own Markdown block structure. */
const BLOCK_LINE = /^(\s{2,}|\t|\s*([-*+>#|]\s|\|))/;

/**
 * Agents often write a numbered packet on one line: "Please confirm: 1. Scope.
 * 2. Budget." Markdown only sees a list when each item starts its own line, so
 * this puts them there. A run must count up from 1, and every number must follow
 * punctuation, so prose such as "finish step 1. Then step 2." is left alone.
 */
export function formatDecisionPacket(text: string): string {
  if (/^\s*(```|~~~)/m.test(text)) return text;
  const lines = text.split(/\r?\n/);
  return lines
    .map((line, index) => {
      if (BLOCK_LINE.test(line)) return line;
      const starts: number[] = [];
      for (const match of line.matchAll(INLINE_MARKER)) {
        const start = match.index + match[1]!.length;
        const insideCode = line.slice(0, start).split("`").length % 2 === 0;
        if (!insideCode && Number(match[2]) === starts.length + 1) {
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
