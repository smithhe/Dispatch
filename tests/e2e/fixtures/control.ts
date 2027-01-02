/** Typed client for the private `/__e2e/*` control plane of `dispatch-e2e-server`. */

export type CompactMode = "ok" | "expired" | "unavailable";

export type RuntimeKind = "codex" | "antigravity" | "cursor_cloud";

/** One recorded harness invocation. `turn_id` is absent for native compactions. */
export interface HarnessCall {
  call_seq: number;
  agent_id: string;
  runtime_kind: RuntimeKind;
  session_id: string;
  turn_id?: string;
  prompt_snippet: string;
  handle_in?: unknown;
  handle_out?: unknown;
  reused: boolean;
  steers: string[];
  interrupted: boolean;
  compact_outcome?: CompactMode | "unsupported";
  had_mcp_bridge: boolean;
}

export interface WorkerQuestionInput {
  question: string;
  title?: string;
  options?: string[];
  orgId?: string;
  ticketId?: string;
  agentId?: string;
}

export interface WorkerQuestion {
  question_id: string;
  decision_card_id: string;
  ticket_id: string;
  org_id: string;
}

export class ControlClient {
  constructor(private readonly controlUrl: string) {}

  /** Swaps in a freshly seeded backend. Sessions are dropped too, so every test signs in. */
  async reset({ clearSessions = true } = {}): Promise<void> {
    await this.post("/__e2e/reset", { clear_sessions: clearSessions });
  }

  /** Resolves once a scripted turn has parked on gate `name`. */
  async waitGate(name: string, timeoutMs = 15_000): Promise<void> {
    await this.request(
      "GET",
      `/__e2e/gates/${encodeURIComponent(name)}/wait?timeout_ms=${timeoutMs}`,
    );
  }

  async releaseGate(name: string): Promise<void> {
    await this.post(`/__e2e/gates/${encodeURIComponent(name)}/release`);
  }

  async setCompactMode(mode: CompactMode): Promise<void> {
    await this.post("/__e2e/compact-mode", { mode });
  }

  /** Changes who the identity provider signs in from now on. */
  async setOidcSubject(subject: string): Promise<void> {
    await this.post("/__e2e/oidc/subject", { subject });
  }

  async getHarnessCalls(): Promise<HarnessCall[]> {
    const body = await this.request<{ calls: HarnessCall[] }>(
      "GET",
      "/__e2e/harness/calls",
    );
    return body.calls;
  }

  async clearHarnessCalls(): Promise<void> {
    await this.post("/__e2e/harness/calls/clear");
  }

  /** Asks the owner a question on a ticket, as a working agent would. */
  async createWorkerQuestion(
    input: WorkerQuestionInput,
  ): Promise<WorkerQuestion> {
    return this.post<WorkerQuestion>("/__e2e/worker/question", {
      question: input.question,
      title: input.title,
      options: input.options,
      org_id: input.orgId,
      ticket_id: input.ticketId,
      agent_id: input.agentId,
    });
  }

  private post<T = unknown>(path: string, body?: unknown): Promise<T> {
    return this.request<T>("POST", path, body);
  }

  private async request<T = unknown>(
    method: "GET" | "POST",
    path: string,
    body?: unknown,
  ): Promise<T> {
    const response = await fetch(`${this.controlUrl}${path}`, {
      method,
      headers:
        body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    if (!response.ok) {
      throw new Error(
        `control plane ${method} ${path} returned ${response.status}: ${text}`,
      );
    }
    return JSON.parse(text) as T;
  }
}
