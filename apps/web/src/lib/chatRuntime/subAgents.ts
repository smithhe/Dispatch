import type {
  AgentChatEventItem,
  ChatSubAgentItem,
  ChatSubAgentStatus,
} from "../../types";
import { asRecord, asTrimmedString } from "./payload";

// Session snapshots keep only the latest summary. Recover earlier task and
// result text from the selected sub-agent's ordered event history when available.
export function subAgentDetails(
  agent: ChatSubAgentItem,
  events: AgentChatEventItem[],
) {
  const targetId = agent.id.trim();
  let runtime: string | undefined;
  let model: string | undefined;
  let prompt: string | undefined;
  let task: string | undefined;
  let output: string | undefined;
  for (const event of events) {
    if (event.event_type !== "sub_agent_updated") continue;
    const payload = asRecord(event.payload);
    if (asTrimmedString(payload.sub_agent_id) !== targetId) continue;
    runtime = asTrimmedString(payload.runtime_kind) ?? runtime;
    model = asTrimmedString(payload.model) ?? model;
    prompt = asTrimmedString(payload.prompt) ?? prompt;
    const summary = asTrimmedString(payload.summary);
    const rawStatus = asTrimmedString(payload.status) ?? "running";
    const status: ChatSubAgentStatus =
      rawStatus === "completed"
        ? "completed"
        : rawStatus === "failed"
          ? "failed"
          : "running";
    if (status === "running" && summary) task ??= summary;
    const terminal = status === "completed" || status === "failed";
    output =
      asTrimmedString(payload.output) ??
      (terminal ? summary : undefined) ??
      output;
  }
  return { runtime, model, task: prompt ?? task, output };
}
