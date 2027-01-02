export type ChatToolCallKind = "reasoning" | "command" | "file_edit" | "tool";

const HIDDEN_TOOL_MESSAGE_WRAPPERS = new Set([
  "usermessage",
  "agentmessage",
  "assistantmessage",
]);

const REASONING_TOOL_NAMES = new Set([
  "reasoning",
  "thinking",
  "thought",
  "reasoningitem",
  "thinkingblock",
  "agentreasoning",
]);

const COMMAND_TOOL_NAMES = new Set([
  "commandexecution",
  "execcommand",
  "runcommand",
  "runshell",
  "shell",
  "bash",
  "terminal",
  "executecommand",
  "localcommand",
]);

const FILE_EDIT_TOOL_NAMES = new Set([
  "filechange",
  "applypatch",
  "editfile",
  "writefile",
  "createfile",
  "deletefile",
  "patchfile",
  "multiedit",
  "strreplace",
  "replacefilecontent",
]);

const HUMANIZED_TOOL_LABELS: Record<string, string> = {
  mcptoolcall: "MCP Tool",
  websearch: "Web Search",
  webfetch: "Web Fetch",
  fetchurl: "Web Fetch",
  readfile: "Read File",
  viewfile: "Read File",
  listfiles: "List Files",
  listdir: "List Files",
  findbyname: "List Files",
  glob: "List Files",
  grep: "Search",
  grepsearch: "Search",
  searchfiles: "Search",
  codesearch: "Search",
};

function normalizeToolNameKey(toolName: string): string {
  return toolName.trim().toLowerCase().replace(/[\s_-]+/g, "");
}

/**
 * Returns true for internal harness message wrapper events (`userMessage`,
 * `agentMessage`, `assistantMessage`, etc.) that should never appear as tool cards.
 */
export function isHiddenToolMessageWrapper(toolName: string): boolean {
  return HIDDEN_TOOL_MESSAGE_WRAPPERS.has(normalizeToolNameKey(toolName));
}

/**
 * The exact MCP tool name without the wrapper a harness put around it: `MCP Tool x`,
 * `MCP: x`, `mcp__server__x`. Dispatch's own tools drop the server; others keep it as
 * `server:tool`. Names without a wrapper are returned as they are.
 */
export function stripMcpToolWrapper(toolName: string): string {
  const name = toolName
    .trim()
    .replace(/^mcp(?:[ _]tool(?:\s*[:/-]\s*|\s+)|:\s*)(?=\S+$)/i, "")
    .replace(/^mcp__(.+?)__(?=.)/i, "$1:");
  // `dispatch-` only counts before a bare tool name, not in another server's name.
  return name.replace(/^dispatch(?:[:/](?=.)|-(?=\w+$))/i, "");
}

/** Whether a label is a code identifier, such as `open_agent_room` or `server:tool`. */
export function isToolIdentifier(displayName: string): boolean {
  return /^\S*[_:]\S*$/.test(displayName);
}

/**
 * Classifies a real tool/reasoning event into a semantic kind and clean display label.
 */
export function classifyToolCall(toolName: string): {
  kind: ChatToolCallKind;
  displayName: string;
} {
  const trimmed = toolName.trim();
  const normalized = normalizeToolNameKey(trimmed);
  if (REASONING_TOOL_NAMES.has(normalized)) {
    return { kind: "reasoning", displayName: "Reasoning" };
  }
  if (COMMAND_TOOL_NAMES.has(normalized)) {
    return { kind: "command", displayName: "Command" };
  }
  if (FILE_EDIT_TOOL_NAMES.has(normalized)) {
    return { kind: "file_edit", displayName: "File Edit" };
  }
  const knownLabel = HUMANIZED_TOOL_LABELS[normalized];
  if (knownLabel) {
    return { kind: "tool", displayName: knownLabel };
  }
  return { kind: "tool", displayName: stripMcpToolWrapper(trimmed) || "Tool" };
}
