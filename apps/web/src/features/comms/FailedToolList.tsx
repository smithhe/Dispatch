import { classifyToolCall } from "../../lib/chatRuntime";
import type { FailedToolCall } from "./toolFailures";

/** The concrete tool name, as in /chat; hover for exactly what the harness sent. */
export function ToolName({ toolName }: { toolName: string }) {
  return (
    <span className="comms-tool-name" title={toolName}>
      {classifyToolCall(toolName).displayName}
    </span>
  );
}

export function FailedToolList({ tools }: { tools: readonly FailedToolCall[] }) {
  return (
    <ul className="comms-failed-tools" aria-label="Failed tool calls">
      {tools.map((tool) => (
        <li key={tool.callId}>
          <ToolName toolName={tool.toolName} />
          <span className="tool-failure-reason">
            {tool.summary ?? "No reason was given."}
          </span>
        </li>
      ))}
    </ul>
  );
}
