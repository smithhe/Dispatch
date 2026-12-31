import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  CSRF_HEADER_NAME,
  createApiClient,
  createSseParser,
} from "./client";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

describe("createApiClient", () => {
  it("supports async getBearerToken and forces credentials: omit on bearer, public, and worker requests", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () =>
      jsonResponse({
        subject: "owner-1",
        session_id: "sess_1",
        auth_method: "native_bearer",
        expires_at: "2026-12-31T00:00:00Z",
      }),
    );

    const client = createApiClient({
      baseUrl: "http://127.0.0.1:8080/",
      fetchImpl,
      credentials: "include",
      getBearerToken: async () => "dsp_own_async_token_123",
    });

    await client.getMeta();
    expect(fetchImpl).toHaveBeenLastCalledWith(
      "http://127.0.0.1:8080/api/v1/meta",
      expect.objectContaining({ credentials: "omit" }),
    );

    await client.getAuthMe();
    const authInit = fetchImpl.mock.calls[1]?.[1];
    expect(authInit?.credentials).toBe("omit");
    expect((authInit?.headers as Headers).get("Authorization")).toBe(
      "Bearer dsp_own_async_token_123",
    );

    await client.getWorkerMe();
    const workerInit = fetchImpl.mock.calls[2]?.[1];
    expect(workerInit?.credentials).toBe("omit");
    expect((workerInit?.headers as Headers).get("Authorization")).toBe(
      "Bearer dsp_own_async_token_123",
    );
  });

  it("scopes options.credentials to cookie-auth requests and auto-fetches CSRF on cookie mutations", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async (input) => {
      const url = String(input);
      if (url.endsWith("/api/v1/auth/csrf")) {
        return jsonResponse({ csrf_token: "csrf_auto_fetched_456" });
      }
      return jsonResponse({
        id: "view_1",
        org_id: "org_1",
        name: "Blocked",
        layout: "board",
        filters: { blocked_only: true },
        created_at: "2026-12-13T00:00:00Z",
        updated_at: "2026-12-13T00:00:00Z",
      }, 201);
    });

    const client = createApiClient({
      fetchImpl,
      credentials: "same-origin",
      getCsrfToken: async () => null,
    });

    const created = await client.createSavedView({
      name: "Blocked",
      layout: "board",
      filters: { blocked_only: true },
    });
    expect(created.id).toBe("view_1");

    expect(fetchImpl).toHaveBeenCalledTimes(2);
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe("/api/v1/auth/csrf");
    expect(fetchImpl.mock.calls[0]?.[1]?.credentials).toBe("same-origin");

    const postInit = fetchImpl.mock.calls[1]?.[1];
    expect(postInit?.method).toBe("POST");
    expect(postInit?.credentials).toBe("same-origin");
    expect((postInit?.headers as Headers).get(CSRF_HEADER_NAME)).toBe(
      "csrf_auto_fetched_456",
    );
  });

  it("supports async getCsrfToken without triggering an extra /auth/csrf request", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () =>
      jsonResponse({ revoked: true }),
    );
    const client = createApiClient({
      fetchImpl,
      getCsrfToken: async () => "csrf_from_provider_789",
    });

    await client.logout();
    expect(fetchImpl).toHaveBeenCalledTimes(1);
    const headers = fetchImpl.mock.calls[0]?.[1]?.headers as Headers;
    expect(headers.get(CSRF_HEADER_NAME)).toBe("csrf_from_provider_789");
  });

  it("validates bearer and CSRF tokens before calling Headers.set without echoing secrets", async () => {
    const fetchImpl = vi.fn<typeof fetch>();
    const secretBearer = "super_secret_bearer\r\nInjected: yes";
    const clientBadBearer = createApiClient({
      fetchImpl,
      getBearerToken: () => secretBearer,
    });

    let bearerError: unknown;
    try {
      await clientBadBearer.getAuthMe();
    } catch (err) {
      bearerError = err;
    }
    expect(bearerError).toBeInstanceOf(TypeError);
    expect((bearerError as Error).message).not.toContain("super_secret_bearer");
    expect(fetchImpl).not.toHaveBeenCalled();

    const secretCsrf = "super_secret_csrf with space";
    const clientBadCsrf = createApiClient({
      fetchImpl,
      getCsrfToken: () => secretCsrf,
    });

    let csrfError: unknown;
    try {
      await clientBadCsrf.logout();
    } catch (err) {
      csrfError = err;
    }
    expect(csrfError).toBeInstanceOf(TypeError);
    expect((csrfError as Error).message).not.toContain("super_secret_csrf");
    expect(fetchImpl).not.toHaveBeenCalled();
  });

  it("surfaces structured ApiError payloads and builds query strings cleanly for owner endpoints", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async (input) => {
      const url = String(input);
      if (url.startsWith("/api/v1/tickets?")) {
        return jsonResponse({
          org_id: "org_1",
          tickets: [],
          stage_counts: [],
          total: 0,
        });
      }
      if (url.startsWith("/api/v1/projects?")) {
        return jsonResponse({
          org_id: "org_1",
          projects: [],
        });
      }
      if (url.startsWith("/api/v1/inbox?")) {
        return jsonResponse({
          org_id: "org_1",
          cards: [],
          pending_count: 0,
          resolved_count: 0,
          total: 0,
        });
      }
      return jsonResponse(
        { error: "conflict", message: "ticket workflow transition rejected" },
        409,
      );
    });

    const client = createApiClient({
      fetchImpl,
      getBearerToken: () => "dsp_own_valid",
    });

    await client.listTickets({
      product_id: "prod_1",
      project_id: "proj_1",
      blocked_only: true,
      q: "oidc",
    });
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe(
      "/api/v1/tickets?product_id=prod_1&project_id=proj_1&blocked_only=true&q=oidc",
    );

    await client.listTickets({
      include_completed: true,
    });
    expect(String(fetchImpl.mock.calls[1]?.[0])).toBe(
      "/api/v1/tickets?include_completed=true",
    );

    await client.listProjects({
      product_id: "prod_1",
      status: "active",
    });
    expect(String(fetchImpl.mock.calls[2]?.[0])).toBe(
      "/api/v1/projects?product_id=prod_1&status=active",
    );

    await client.listInbox({
      product_id: "prod_1",
      project_id: "proj_1",
      status: "pending",
    });
    expect(String(fetchImpl.mock.calls[3]?.[0])).toBe(
      "/api/v1/inbox?status=pending&product_id=prod_1&project_id=proj_1",
    );

    await expect(
      client.transitionTicketStage("tkt_1", { target_stage: "done" }),
    ).rejects.toMatchObject({
      name: "ApiError",
      status: 409,
      code: "conflict",
      message: "ticket workflow transition rejected",
    } satisfies Partial<ApiError>);
  });

  it("throws a structured ApiError when the auto-fetched CSRF payload is malformed", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () =>
      jsonResponse({ unexpected: true }),
    );
    const client = createApiClient({ fetchImpl });

    await expect(client.logout()).rejects.toMatchObject({
      name: "ApiError",
      status: 500,
      code: "invalid_csrf_response",
    } satisfies Partial<ApiError>);
  });

  it("validates path segments and enforces CSRF on Atlas workspace mutation endpoints", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async (input) => {
      const url = String(input);
      if (url.endsWith("/api/v1/auth/csrf")) {
        return jsonResponse({ csrf_token: "csrf_atlas_999" });
      }
      if (url.endsWith("/api/v1/ai/chat")) {
        return jsonResponse({
          status: "answered",
          reply: "Grounded",
          grounded_entities: [],
          redaction_applied: false,
        });
      }
      return jsonResponse({
        agent_id: "agent_1",
        token_id: "wtok_1",
        bearer_token: "dsp_wrk_test",
        expires_at: "2026-12-31T00:00:00Z",
        revoked_count: 1,
      });
    });

    const client = createApiClient({
      fetchImpl,
      credentials: "same-origin",
      getCsrfToken: async () => null,
    });

    for (const badId of ["", "   ", "../etc", "a/b", "id?x=1", "id#frag"]) {
      await expect(
        client.resolveInboxCard(badId, { action: "accept" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.updateAgentConfig(badId, { availability: "paused" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.rotateAgentToken(badId, { ttl_secs: 3600 }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(client.stopProject(badId, {})).rejects.toBeInstanceOf(
        TypeError,
      );
      await expect(
        client.updateRoutine(badId, { enabled: false }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.updateProduct(badId, { name: "Test" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.updateProductPolicy(badId, {
          allowed_repositories: [],
          auto_merge_repositories: [],
          allowed_environments: [],
          allowed_actions: [],
        }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.updateLinearMappings(badId, { mappings: [] }),
      ).rejects.toBeInstanceOf(TypeError);
    }
    expect(fetchImpl).not.toHaveBeenCalled();

    // Cookie-auth mutations automatically fetch and attach CSRF header.
    await client.rotateAgentToken("agent_1", { ttl_secs: 3600 });
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe("/api/v1/auth/csrf");
    const rotateHeaders = fetchImpl.mock.calls[1]?.[1]?.headers as Headers;
    expect(rotateHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_atlas_999");

    await client.sendAiChat({ message: "Hello" });
    const aiHeaders = fetchImpl.mock.calls[3]?.[1]?.headers as Headers;
    expect(aiHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_atlas_999");

    await client.createProduct({ name: "Website", description: "Public site" });
    expect(String(fetchImpl.mock.calls[5]?.[0])).toBe("/api/v1/products");
    const prodHeaders = fetchImpl.mock.calls[5]?.[1]?.headers as Headers;
    expect(prodHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_atlas_999");
  });

  it("validates chat session IDs, encodes filter queries, and attaches CSRF tokens on chat mutations", async () => {
    const fetchImpl = vi.fn(
      async (input: RequestInfo | URL, _init?: RequestInit) => {
        const url = String(input);
        if (url.endsWith("/api/v1/auth/csrf")) {
          return jsonResponse({ csrf_token: "csrf_chat_777" });
        }
        return jsonResponse({ ok: true });
      },
    );

    const client = createApiClient({
      fetchImpl,
      credentials: "same-origin",
      getCsrfToken: async () => null,
    });

    for (const badId of ["", "   ", "../etc", "a/b", "id?x=1", "id#frag"]) {
      await expect(client.getChatSession(badId)).rejects.toBeInstanceOf(
        TypeError,
      );
      await expect(
        client.updateChatSession(badId, { pinned: true }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.postChatMessage(badId, { content: "hi" }),
      ).rejects.toBeInstanceOf(TypeError);
    }
    expect(fetchImpl).not.toHaveBeenCalled();

    await client.listChatSessions({
      org_id: "org_demo",
      agent_id: "agent_codex",
      scope_kind: "product",
      product_id: "prod_core",
      include_archived: true,
    });
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe(
      "/api/v1/chat/sessions?org_id=org_demo&agent_id=agent_codex&scope_kind=product&product_id=prod_core&include_archived=true",
    );

    await client.createChatSession({
      agent_id: "agent_codex",
      scope_kind: "product",
      product_id: "prod_core",
      pinned: true,
    });
    expect(String(fetchImpl.mock.calls[1]?.[0])).toBe("/api/v1/auth/csrf");
    expect(String(fetchImpl.mock.calls[2]?.[0])).toBe("/api/v1/chat/sessions");
    const createHeaders = fetchImpl.mock.calls[2]?.[1]?.headers as Headers;
    expect(createHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_chat_777");

    await client.updateChatSession(
      "chat_abc123",
      { title: "Pinned Review", pinned: false },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[4]?.[0])).toBe(
      "/api/v1/chat/sessions/chat_abc123?org_id=org_demo",
    );
    expect(fetchImpl.mock.calls[4]?.[1]?.method).toBe("PATCH");

    await client.postChatMessage(
      "chat_abc123",
      { content: "Check blockers" },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[6]?.[0])).toBe(
      "/api/v1/chat/sessions/chat_abc123/messages?org_id=org_demo",
    );
    expect(fetchImpl.mock.calls[6]?.[1]?.method).toBe("POST");
  });

  it("supports live chat turn runtime, providers, events, read cursor, diff, rollback, and agent creation", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async (input) => {
      const url = String(input);
      if (url.endsWith("/api/v1/auth/csrf")) {
        return jsonResponse({ csrf_token: "csrf_live_999" });
      }
      if (url.endsWith("/api/v1/chat/providers")) {
        return jsonResponse({ providers: [] });
      }
      if (url.includes("/turns") && url.includes("/diff")) {
        return jsonResponse({
          session_id: "chat_live_1",
          turn_id: "turn_1",
          checkpoint_ref: "refs/dispatch/checkpoints/chat_live_1/1",
          base_ref: "HEAD",
          stat: "1 file changed",
          unified_diff: "+hello",
          truncated: false,
          redaction_applied: false,
        });
      }
      if (url.includes("/checkpoints/") && url.includes("/rollback")) {
        return jsonResponse({
          session: { id: "chat_live_1" },
          turn_id: "turn_1",
          checkpoint_ref: "refs/dispatch/checkpoints/chat_live_1/1",
          restored_commit_sha: "1111111111111111111111111111111111111111",
          audit_event_seq: 4,
        });
      }
      if (url.includes("/events")) {
        return jsonResponse({
          session_id: "chat_live_1",
          events: [],
          latest_seq: 0,
        });
      }
      return jsonResponse({ ok: true });
    });

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl,
    });

    await client.listChatProviders();
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/providers",
    );

    await client.createAgent({
      team_id: "team_core",
      name: "Builder",
      role: "Engineer",
      runtime_kind: "codex",
      chat_autonomy_mode: "auto_edit",
    });
    expect(String(fetchImpl.mock.calls[2]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/agents",
    );
    expect(fetchImpl.mock.calls[2]?.[1]?.method).toBe("POST");

    await client.createChatTurn(
      "chat_live_1",
      { content: "Implement fix", mode: "send" },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[4]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/turns?org_id=org_demo",
    );

    await client.listChatTurns("chat_live_1", "org_demo");
    expect(String(fetchImpl.mock.calls[5]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/turns?org_id=org_demo",
    );

    await client.steerChatTurn(
      "chat_live_1",
      "turn_1",
      { content: "Use minimal diff" },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[7]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/turns/turn_1/steer?org_id=org_demo",
    );

    await client.interruptChatTurn(
      "chat_live_1",
      "turn_1",
      { reason: "stop" },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[9]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/turns/turn_1/interrupt?org_id=org_demo",
    );

    await client.listChatEvents("chat_live_1", {
      orgId: "org_demo",
      sinceSeq: 3,
    });
    expect(String(fetchImpl.mock.calls[10]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/events?org_id=org_demo&since_seq=3",
    );

    await client.markChatSessionRead(
      "chat_live_1",
      { read_seq: 3 },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[12]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/read?org_id=org_demo",
    );

    await client.getChatTurnDiff("chat_live_1", "turn_1", "org_demo");
    expect(String(fetchImpl.mock.calls[13]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/turns/turn_1/diff?org_id=org_demo",
    );

    await client.rollbackChatCheckpoint("chat_live_1", "turn_1", {
      orgId: "org_demo",
    });
    expect(String(fetchImpl.mock.calls[15]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/checkpoints/turn_1/rollback?org_id=org_demo",
    );

    await client.resolveChatApproval(
      "chat_live_1",
      "card_live_1",
      { approve: true, org_id: "org_demo" },
      { orgId: "org_demo" },
    );
    expect(String(fetchImpl.mock.calls[17]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/approvals/card_live_1/resolve?org_id=org_demo",
    );
    expect(fetchImpl.mock.calls[17]?.[1]?.method).toBe("POST");

    expect(
      client.chatSessionStreamUrl("chat_live_1", {
        orgId: "org_demo",
        sinceSeq: 5,
      }),
    ).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_live_1/stream?org_id=org_demo&since_seq=5",
    );
    expect(
      client.chatSessionWsUrl("chat_live_1", {
        orgId: "org_demo",
        sinceSeq: 5,
      }),
    ).toBe(
      "wss://dispatch.example.test/api/v1/chat/sessions/chat_live_1/ws?org_id=org_demo&since_seq=5",
    );
    expect(client.orgChatStreamUrl("org_demo")).toBe(
      "https://dispatch.example.test/api/v1/chat/stream?org_id=org_demo",
    );

    // Verify CSRF headers are attached on every live chat mutation endpoint.
    const createTurnHeaders = fetchImpl.mock.calls[4]?.[1]?.headers as Headers;
    expect(createTurnHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");
    const steerHeaders = fetchImpl.mock.calls[7]?.[1]?.headers as Headers;
    expect(steerHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");
    const interruptHeaders = fetchImpl.mock.calls[9]?.[1]?.headers as Headers;
    expect(interruptHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");
    const readHeaders = fetchImpl.mock.calls[12]?.[1]?.headers as Headers;
    expect(readHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");
    const rollbackHeaders = fetchImpl.mock.calls[15]?.[1]?.headers as Headers;
    expect(rollbackHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");
    const resolveApprovalHeaders = fetchImpl.mock.calls[17]?.[1]
      ?.headers as Headers;
    expect(resolveApprovalHeaders.get(CSRF_HEADER_NAME)).toBe("csrf_live_999");

    // Verify domain ID validation rejects malformed IDs on every new live chat method without calling fetch.
    fetchImpl.mockClear();
    for (const badId of ["", "../etc", "a/b", "id?x=1", "id#frag"]) {
      await expect(
        client.createChatTurn(badId, { content: "hi" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(client.listChatTurns(badId)).rejects.toBeInstanceOf(
        TypeError,
      );
      await expect(
        client.steerChatTurn(badId, "turn_1", { content: "hi" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.steerChatTurn("chat_1", badId, { content: "hi" }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.interruptChatTurn(badId, "turn_1"),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.interruptChatTurn("chat_1", badId),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(client.listChatEvents(badId)).rejects.toBeInstanceOf(
        TypeError,
      );
      await expect(client.markChatSessionRead(badId)).rejects.toBeInstanceOf(
        TypeError,
      );
      await expect(
        client.getChatTurnDiff(badId, "turn_1"),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.getChatTurnDiff("chat_1", badId),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.rollbackChatCheckpoint(badId, "turn_1"),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.rollbackChatCheckpoint("chat_1", badId),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.resolveChatApproval(badId, "card_1", { approve: true }),
      ).rejects.toBeInstanceOf(TypeError);
      await expect(
        client.resolveChatApproval("chat_1", badId, { approve: true }),
      ).rejects.toBeInstanceOf(TypeError);
      expect(() => client.chatSessionStreamUrl(badId)).toThrow(TypeError);
      expect(() => client.chatSessionWsUrl(badId)).toThrow(TypeError);
    }
    expect(fetchImpl).not.toHaveBeenCalled();

    // Case-insensitive scheme handling & relative baseUrl resolution for chatSessionWsUrl.
    const upperHttpClient = createApiClient({
      baseUrl: "HTTPS://DISPATCH.EXAMPLE.TEST",
      fetchImpl,
    });
    expect(upperHttpClient.chatSessionWsUrl("chat_live_1")).toBe(
      "wss://DISPATCH.EXAMPLE.TEST/api/v1/chat/sessions/chat_live_1/ws",
    );
    const relativeClient = createApiClient({ fetchImpl });
    const relWs = relativeClient.chatSessionWsUrl("chat_live_1");
    expect(relWs).toMatch(
      /^wss?:\/\/[^/]+\/api\/v1\/chat\/sessions\/chat_live_1\/ws$/,
    );
    const subpathClient = createApiClient({ baseUrl: "/dispatch", fetchImpl });
    const subpathWs = subpathClient.chatSessionWsUrl("chat_live_1");
    expect(subpathWs).toMatch(
      /^wss?:\/\/[^/]+\/dispatch\/api\/v1\/chat\/sessions\/chat_live_1\/ws$/,
    );
    const protoRelativeClient = createApiClient({
      baseUrl: "//api.example.com",
      fetchImpl,
    });
    expect(protoRelativeClient.chatSessionWsUrl("chat_live_1")).toMatch(
      /^wss?:\/\/api\.example\.com\/api\/v1\/chat\/sessions\/chat_live_1\/ws$/,
    );
  });

  it("supports all runtime provider setup endpoints with CSRF headers and runtime_kind validation", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () =>
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      }),
    );

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl,
      getCsrfToken: () => "csrf_prov_42",
    });

    await client.listProviders("org_1");
    await client.updateProvider(
      "cursor_cloud",
      { mode: "local_acp", binary_path: "cursor-agent" },
      { orgId: "org_1" },
    );
    await client.startProviderAuth("antigravity", { orgId: "org_1" });
    await client.getProviderAuthStatus("antigravity", "org_1");
    await client.submitProviderAuthCode(
      "antigravity",
      { code: "oauth-code-1" },
      { orgId: "org_1" },
    );
    await client.cancelProviderAuth("antigravity", { orgId: "org_1" });
    await client.testProvider("codex", { orgId: "org_1" });
    await client.deleteProviderCredentials("codex", { orgId: "org_1" });

    expect(fetchImpl).toHaveBeenCalledTimes(8);
    expect(fetchImpl.mock.calls[0]?.[0]).toBe(
      "https://dispatch.example.test/api/v1/providers?org_id=org_1",
    );
    expect(fetchImpl.mock.calls[1]?.[1]?.method).toBe("PUT");
    expect(
      (fetchImpl.mock.calls[1]?.[1]?.headers as Headers).get(CSRF_HEADER_NAME),
    ).toBe("csrf_prov_42");
    expect(fetchImpl.mock.calls[2]?.[0]).toBe(
      "https://dispatch.example.test/api/v1/providers/antigravity/auth/start?org_id=org_1",
    );
    expect(fetchImpl.mock.calls[4]?.[0]).toBe(
      "https://dispatch.example.test/api/v1/providers/antigravity/auth/submit-code?org_id=org_1",
    );
    expect(fetchImpl.mock.calls[7]?.[1]?.method).toBe("DELETE");
    expect(
      (fetchImpl.mock.calls[7]?.[1]?.headers as Headers).get(CSRF_HEADER_NAME),
    ).toBe("csrf_prov_42");

    // Reject invalid runtime_kind values before invoking fetch.
    fetchImpl.mockClear();
    await expect(
      // @ts-expect-error testing invalid runtime_kind rejection
      client.testProvider("../codex"),
    ).rejects.toBeInstanceOf(TypeError);
    expect(fetchImpl).not.toHaveBeenCalled();
  });

  it("passes org_id to listChatProviders and streams SSE events with since_seq reconnect replay and clean teardown", async () => {
    const encoder = new TextEncoder();
    let callCount = 0;

    const fetchImpl = vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input);
      if (url.includes("/api/v1/chat/providers")) {
        return jsonResponse({ providers: [] });
      }
      if (url.includes("/api/v1/chat/sessions/chat_sse_1/stream")) {
        callCount += 1;
        if (callCount === 1) {
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(encoder.encode(": keepalive\n\n"));
              controller.enqueue(
                encoder.encode(
                  'id: 1\nevent: delta_text\ndata: {"org_id":"org_1","session_id":"chat_sse_1","seq":1,"turn_id":"turn_1","event_type":"delta_text","payload":{"event_type":"delta_text","delta":"Hello "},"created_at":"2026-12-13T18:00:00Z"}\n\n',
                ),
              );
              controller.close();
            },
          });
          return new Response(stream, {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          });
        }
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            // Replay duplicate seq 1 (must be ignored) followed by seq 2.
            controller.enqueue(
              encoder.encode(
                'id: 1\nevent: delta_text\ndata: {"org_id":"org_1","session_id":"chat_sse_1","seq":1,"turn_id":"turn_1","event_type":"delta_text","payload":{"event_type":"delta_text","delta":"Hello "},"created_at":"2026-12-13T18:00:00Z"}\n\n',
              ),
            );
            controller.enqueue(
              encoder.encode(
                'id: 2\nevent: delta_text\ndata: {"org_id":"org_1","session_id":"chat_sse_1","seq":2,"turn_id":"turn_1","event_type":"delta_text","payload":{"event_type":"delta_text","delta":"world"},"created_at":"2026-12-13T18:00:01Z"}\n\n',
              ),
            );
            init?.signal?.addEventListener("abort", () => {
              try {
                controller.close();
              } catch {
                // already closed
              }
            });
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      // Global org stream
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              'event: session_snapshot\ndata: {"org_id":"org_1","session_id":"chat_sse_1","kind":"session_snapshot","needs_attention":true,"last_read_seq":0,"latest_event_seq":2,"unread_count":2,"timestamp":"2026-12-13T18:00:01Z"}\n\n',
            ),
          );
          init?.signal?.addEventListener("abort", () => {
            try {
              controller.close();
            } catch {
              // already closed
            }
          });
        },
      });
      return new Response(stream, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    });

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl,
      credentials: "same-origin",
    });

    await client.listChatProviders("org_1");
    expect(String(fetchImpl.mock.calls[0]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/providers?org_id=org_1",
    );

    // Invalid sessionId rejected synchronously before calling fetch.
    expect(() =>
      client.openChatSessionStream("../bad", { onEvent: () => {} }),
    ).toThrow(TypeError);

    const receivedSeqs: number[] = [];
    const receivedDeltas: string[] = [];
    const states: string[] = [];

    await new Promise<void>((resolve) => {
      const sub = client.openChatSessionStream("chat_sse_1", {
        orgId: "org_1",
        initialRetryMs: 50,
        maxRetryMs: 100,
        onStateChange: (s) => states.push(s),
        onEvent: (ev) => {
          receivedSeqs.push(ev.seq);
          const payload = ev.payload as { delta?: string };
          if (payload.delta) receivedDeltas.push(payload.delta);
          if (ev.seq === 2) {
            sub.close();
            resolve();
          }
        },
      });
    });

    expect(receivedSeqs).toEqual([1, 2]);
    expect(receivedDeltas.join("")).toBe("Hello world");
    // Second connect included since_seq=1, same-origin credentials, cache: "no-store",
    // and strictly CORS-safe headers (no Cache-Control or Last-Event-ID).
    expect(String(fetchImpl.mock.calls[1]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_sse_1/stream?org_id=org_1",
    );
    expect(fetchImpl.mock.calls[1]?.[1]?.credentials).toBe("same-origin");
    expect(fetchImpl.mock.calls[1]?.[1]?.cache).toBe("no-store");
    const firstHeaders = fetchImpl.mock.calls[1]?.[1]?.headers as Headers;
    expect(firstHeaders.has("Cache-Control")).toBe(false);
    expect(firstHeaders.has("Last-Event-ID")).toBe(false);

    expect(String(fetchImpl.mock.calls[2]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_sse_1/stream?org_id=org_1&since_seq=1",
    );
    const secondHeaders = fetchImpl.mock.calls[2]?.[1]?.headers as Headers;
    expect(secondHeaders.has("Cache-Control")).toBe(false);
    expect(secondHeaders.has("Last-Event-ID")).toBe(false);
    expect(states).toContain("reconnecting");
    expect(states[states.length - 1]).toBe("closed");

    // Global org chat stream test.
    const orgEvents: number[] = [];
    await new Promise<void>((resolve) => {
      const sub = client.openGlobalChatStream({
        orgId: "org_1",
        onEvent: (ev) => {
          orgEvents.push(ev.unread_count ?? 0);
          sub.close();
          resolve();
        },
      });
    });
    expect(orgEvents).toEqual([2]);
  });

  it("handles SSE parser edge cases, 4xx stop-retry, 5xx retry, non-SSE 200 rejection, null JSON ignoring, bearer auth, and AbortSignal", async () => {
    // 1. Parser: standalone \r, split \r\n across chunks, multiline data, discard unterminated trailing frame on EOF.
    const frames: { event?: string; id?: string; data: string }[] = [];
    const parser = createSseParser((f) => frames.push(f));
    parser.push("event: alpha\rid: 1\rdata: line1\rdata: line2\r\r");
    parser.push("event: split\r");
    parser.push("\ndata: ok\r\n\r");
    parser.push("\ndata: unterminated_at_eof");
    parser.flush();
    expect(frames).toEqual([
      { event: "alpha", id: "1", data: "line1\nline2" },
      { event: "split", id: undefined, data: "ok" },
    ]);

    // 1b. Large multi-frame catch-up chunk (>2 MiB total of small frames) drains cleanly without dropping frames;
    //     a single >2 MiB unterminated line is dropped safely.
    const bulkFrames: { data: string }[] = [];
    const bulkParser = createSseParser((f) => bulkFrames.push(f));
    const singleFrame = `data: ${"x".repeat(200)}\n\n`;
    const frameCount = 11_000; // ~2.29 MiB in a single chunk
    bulkParser.push(singleFrame.repeat(frameCount));
    expect(bulkFrames).toHaveLength(frameCount);

    const oversizedFrames: { data: string }[] = [];
    const oversizedParser = createSseParser((f) => oversizedFrames.push(f));
    oversizedParser.push(`data: ${"y".repeat(2_200_000)}\n\ndata: after_ok\n\n`);
    expect(oversizedFrames).toEqual([{ event: undefined, id: undefined, data: "after_ok" }]);

    // 1c. Chunk-split oversized line (>2 MiB ending right before \n) discards the rest of its
    //     frame (`same_frame`) and recovers cleanly on `next_frame`.
    const splitOversizedFrames: { data: string }[] = [];
    const splitOversizedParser = createSseParser((f) =>
      splitOversizedFrames.push(f),
    );
    splitOversizedParser.push(`data: ${"z".repeat(2_200_000)}`);
    splitOversizedParser.push("\ndata: same_frame\n\ndata: next_frame\n\n");
    expect(splitOversizedFrames).toEqual([
      { event: undefined, id: undefined, data: "next_frame" },
    ]);

    // 2. Deterministic 401 stops retrying immediately without looping.
    const fetch401 = vi.fn<typeof fetch>(async () =>
      jsonResponse({ error: "unauthorized", message: "sign in required" }, 401),
    );
    const client401 = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetch401,
    });
    const states401: string[] = [];
    const errors401: unknown[] = [];
    await new Promise<void>((resolve) => {
      client401.openChatSessionStream("chat_401", {
        initialRetryMs: 50,
        maxRetries: 3,
        onError: (e) => errors401.push(e),
        onStateChange: (s) => {
          states401.push(s);
          if (s === "error") resolve();
        },
        onEvent: () => {},
      });
    });
    expect(fetch401).toHaveBeenCalledTimes(1);
    expect(errors401[0]).toBeInstanceOf(ApiError);
    expect(states401[states401.length - 1]).toBe("error");

    // 3. 200 text/html (non-SSE) does NOT reset retryCount and stops cleanly after maxRetries.
    const fetchHtml = vi.fn<typeof fetch>(
      async () =>
        new Response("<html>login</html>", {
          status: 200,
          headers: { "Content-Type": "text/html" },
        }),
    );
    const clientHtml = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetchHtml,
    });
    await new Promise<void>((resolve) => {
      clientHtml.openGlobalChatStream({
        initialRetryMs: 50,
        maxRetryMs: 60,
        maxRetries: 1,
        onStateChange: (s) => {
          if (s === "error") resolve();
        },
        onEvent: () => {},
      });
    });
    expect(fetchHtml).toHaveBeenCalledTimes(2);

    // 4. 503 retries and succeeds with Bearer token (credentials: "omit"), ignores JSON null/array frames, and honors NaN sinceSeq.
    const encoder = new TextEncoder();
    let attempt = 0;
    const fetch503 = vi.fn<typeof fetch>(async (_input, init) => {
      attempt += 1;
      if (attempt === 1) {
        return jsonResponse({ error: "unavailable", message: "retry" }, 503);
      }
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(encoder.encode("data: null\n\n"));
          controller.enqueue(encoder.encode("data: [1,2,3]\n\n"));
          controller.enqueue(
            encoder.encode(
              'data: {"org_id":"org_1","session_id":"chat_bearer","seq":5,"event_type":"turn_started","payload":{},"created_at":"2026-12-13T18:00:00Z"}\n\n',
            ),
          );
          init?.signal?.addEventListener("abort", () => {
            try {
              controller.close();
            } catch {
              // already closed
            }
          });
        },
      });
      return new Response(stream, {
        status: 200,
        headers: { "Content-Type": "text/event-stream; charset=utf-8" },
      });
    });

    const clientBearer = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetch503,
      credentials: "include",
      getBearerToken: async () => "dsp_own_stream_token",
    });

    const received: number[] = [];
    const ac = new AbortController();
    await new Promise<void>((resolve) => {
      clientBearer.openChatSessionStream("chat_bearer", {
        sinceSeq: Number.NaN,
        signal: ac.signal,
        initialRetryMs: 50,
        maxRetryMs: 60,
        onEvent: (ev) => {
          received.push(ev.seq);
          ac.abort();
          resolve();
        },
      });
    });
    expect(received).toEqual([5]);
    expect(fetch503).toHaveBeenCalledTimes(2);
    expect(String(fetch503.mock.calls[0]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_bearer/stream",
    );
    expect(fetch503.mock.calls[1]?.[1]?.credentials).toBe("omit");
    expect(
      (fetch503.mock.calls[1]?.[1]?.headers as Headers).get("Authorization"),
    ).toBe("Bearer dsp_own_stream_token");
  });

  it("encodes pagination (limit/before_seq/before_turn_seq) and exclude_deltas query params cleanly", async () => {
    const fetchMock = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
    );

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetchMock,
    });

    await client.getChatSession("chat_pg_1", {
      orgId: "org_1",
      limit: 30,
      beforeSeq: 41,
    });
    await client.getChatSession("chat_pg_1", "org_legacy");
    await client.listChatTurns("chat_pg_1", {
      orgId: "org_1",
      limit: 30,
      beforeTurnSeq: 12,
    });
    await client.listChatEvents("chat_pg_1", {
      orgId: "org_1",
      sinceSeq: 5,
      excludeDeltas: true,
    });

    expect(String(fetchMock.mock.calls[0]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_pg_1?org_id=org_1&limit=30&before_seq=41",
    );
    expect(String(fetchMock.mock.calls[1]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_pg_1?org_id=org_legacy",
    );
    expect(String(fetchMock.mock.calls[2]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_pg_1/turns?org_id=org_1&limit=30&before_turn_seq=12",
    );
    expect(String(fetchMock.mock.calls[3]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_pg_1/events?org_id=org_1&since_seq=5&exclude_deltas=true",
    );
  });

  it("wires listChatSkills and compactChatSession with strict ID validation and CSRF token", async () => {
    const fetchMock = vi.fn(
      async (input: RequestInfo | URL, _init?: RequestInit) => {
        const url = String(input);
        if (url.endsWith("/api/v1/auth/csrf")) {
          return new Response(JSON.stringify({ csrf_token: "csrf_tok_1" }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      },
    );

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetchMock,
    });

    await client.listChatSkills();
    expect(String(fetchMock.mock.calls[0]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/skills",
    );

    await client.listChatSkills({ orgId: "org_1", sessionId: "chat_sk_1" });
    expect(String(fetchMock.mock.calls[1]?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/skills?org_id=org_1&session_id=chat_sk_1",
    );
    expect(() =>
      client.listChatSkills({ sessionId: "../bad" }),
    ).toThrow(TypeError);

    await expect(client.compactChatSession("../bad")).rejects.toThrow(
      TypeError,
    );

    await client.compactChatSession("chat_cmp_1", { orgId: "org_1" });
    const compactCall = fetchMock.mock.calls.find((c) =>
      String(c[0]).includes("/compact"),
    );
    expect(String(compactCall?.[0])).toBe(
      "https://dispatch.example.test/api/v1/chat/sessions/chat_cmp_1/compact?org_id=org_1",
    );
    expect(compactCall?.[1]?.method).toBe("POST");
    expect(
      new Headers(compactCall?.[1]?.headers).get("x-dispatch-csrf"),
    ).toBe("csrf_tok_1");
  });

  it("wires all linked-host and per-agent harness auth endpoints with strict ID validation and CSRF", async () => {
    const fetchMock = vi.fn(
      async (input: RequestInfo | URL, _init?: RequestInit) => {
        const url = String(input);
        if (url.endsWith("/api/v1/auth/csrf")) {
          return jsonResponse({ csrf_token: "csrf_hosts_1" });
        }
        return jsonResponse({ ok: true });
      },
    );

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetchMock,
    });

    await client.listHosts("org_1");
    await client.createHostPairingToken({ label: "Worker 1" }, { orgId: "org_1" });
    await client.renameHost("host_1", { name: "Renamed Worker" }, { orgId: "org_1" });
    await client.updateHost("host_local", { max_concurrent_runs: 2 }, { orgId: "org_1" });
    await client.updateHost(
      "host_local",
      { clear_max_concurrent_runs: true },
      { orgId: "org_1" },
    );
    await client.unlinkHost("host_1", { orgId: "org_1" });
    await client.getAgentAuth("agt_1", "org_1");
    await client.updateAgentAuth("agt_1", { mode: "managed_local" }, { orgId: "org_1" });
    await client.startAgentAuth("agt_1", { orgId: "org_1" });
    await client.getAgentAuthStatus("agt_1", "org_1");
    await client.submitAgentAuthCode("agt_1", { code: "oauth-code" }, { orgId: "org_1" });
    await client.cancelAgentAuth("agt_1", { orgId: "org_1", sessionId: "asess_1" });
    await client.testAgentAuth("agt_1", { orgId: "org_1" });
    await client.signOutAgentAuth("agt_1", { orgId: "org_1" });
    await client.listAgentModels("agt_1", "org_1");
    await client.getModelPolicy("org_1");
    await client.updateModelPolicy(
      { runtime_kind: "codex", allowed_models: ["gpt-5.3-codex"] },
      { orgId: "org_1" },
    );

    const calls = fetchMock.mock.calls.map(([url, init]) => ({
      url: String(url),
      method: init?.method ?? "GET",
      csrf: new Headers(init?.headers).get(CSRF_HEADER_NAME),
    }));

    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/hosts?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/hosts/pairing-tokens?org_id=org_1",
        method: "POST",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/hosts/host_1?org_id=org_1",
        method: "PATCH",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/hosts/host_1?org_id=org_1",
        method: "DELETE",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth?org_id=org_1",
        method: "PUT",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth/start?org_id=org_1",
        method: "POST",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth/status?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth/submit-code?org_id=org_1",
        method: "POST",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth/cancel?org_id=org_1&session_id=asess_1",
        method: "POST",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth/test?org_id=org_1",
        method: "POST",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/auth?org_id=org_1",
        method: "DELETE",
        csrf: "csrf_hosts_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/agents/agt_1/models?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/settings/model-policy?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/settings/model-policy?org_id=org_1",
        method: "PUT",
        csrf: "csrf_hosts_1",
      }),
    );

    await expect(client.renameHost("../bad", { name: "x" })).rejects.toThrow(
      TypeError,
    );
    await expect(client.getAgentAuth("../bad")).rejects.toThrow(TypeError);
    await expect(client.listAgentModels("../bad")).rejects.toThrow(TypeError);
  });

  it("answers and dismisses agent questions with CSRF, org scope, and ID validation", async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () =>
      jsonResponse({ id: "q_1", status: "answered" }),
    );
    const client = createApiClient({
      baseUrl: "http://127.0.0.1:8080",
      fetchImpl,
      getCsrfToken: () => "csrf_token_123",
    });
    const body = {
      answers: [{ question_id: "plan", selected_option_ids: ["canary"] }],
      note: "Go",
    };
    await client.answerQuestion("q_1", body, { orgId: "org_demo" });
    await client.dismissQuestion("q_2");

    const [answer, dismiss] = fetchImpl.mock.calls;
    expect(answer![0]).toBe(
      "http://127.0.0.1:8080/api/v1/questions/q_1/answer?org_id=org_demo",
    );
    expect(answer![1]?.method).toBe("POST");
    expect(JSON.parse(String(answer![1]?.body))).toEqual(body);
    expect(dismiss![0]).toBe(
      "http://127.0.0.1:8080/api/v1/questions/q_2/dismiss",
    );
    expect(dismiss![1]?.method).toBe("POST");
    for (const [, init] of [answer!, dismiss!]) {
      expect((init?.headers as Headers).get(CSRF_HEADER_NAME)).toBe(
        "csrf_token_123",
      );
    }

    await expect(client.answerQuestion("../x", body)).rejects.toThrow();
    await expect(client.dismissQuestion("")).rejects.toThrow();
    expect(fetchImpl).toHaveBeenCalledTimes(2);
  });

  it("wires updateTeam and all Agent Comms REST & SSE endpoints with CSRF and ID validation", async () => {
    const fetchMock = vi.fn(
      async (input: RequestInfo | URL, _init?: RequestInit) => {
        const url = String(input);
        if (url.endsWith("/api/v1/auth/csrf")) {
          return jsonResponse({ csrf_token: "csrf_comms_1" });
        }
        if (url.includes("/api/v1/comms/events/stream")) {
          const frame = `event: turn_started\ndata: ${JSON.stringify({
            org_id: "org_1",
            room_id: "room_1",
            turn_id: "rturn_1",
            event_type: "turn_started",
            payload_json: { turn_id: "rturn_1" },
            created_at: "2026-12-27T18:00:00Z",
          })}\n\n`;
          return new Response(frame, {
            status: 200,
            headers: { "Content-Type": "text/event-stream; charset=utf-8" },
          });
        }
        return jsonResponse({ ok: true });
      },
    );

    const client = createApiClient({
      baseUrl: "https://dispatch.example.test",
      fetchImpl: fetchMock,
    });

    await client.updateTeam(
      "team_eng",
      { lead_agent_id: "agent_lead" },
      { orgId: "org_1" },
    );
    await client.listCommsRooms("org_1");
    await client.createCommsRoom({
      org_id: "org_1",
      title: "Sync Room",
      participant_agent_ids: ["agent_lead"],
    });
    await client.getCommsRoomDetail("room_1", "org_1");
    await client.postCommsRoomMessage(
      "room_1",
      { content: "Hello", mentioned_agent_ids: ["agent_lead"] },
      { orgId: "org_1" },
    );
    await client.pauseCommsRoom("room_1", "org_1");
    await client.continueCommsRoom("room_1", "org_1");
    await client.closeCommsRoom("room_1", "org_1");
    await client.resolveCommsRoomApproval(
      "room_1",
      "card_1",
      { approve: false, note: "Not yet" },
      "org_1",
    );
    await client.inviteCommsRoomParticipant(
      "room_1",
      { agent_id: "agent_qa" },
      { orgId: "org_1" },
    );

    expect(client.commsEventsStreamUrl("org_1")).toBe(
      "https://dispatch.example.test/api/v1/comms/events/stream?org_id=org_1",
    );

    const receivedTypes: string[] = [];
    const ac = new AbortController();
    await new Promise<void>((resolve) => {
      client.openCommsEventsStream({
        orgId: "org_1",
        signal: ac.signal,
        onEvent: (ev) => {
          receivedTypes.push(ev.event_type);
          ac.abort();
          resolve();
        },
      });
    });
    expect(receivedTypes).toEqual(["turn_started"]);

    const calls = fetchMock.mock.calls.map(([url, init]) => ({
      url: String(url),
      method: init?.method ?? "GET",
      csrf: new Headers(init?.headers).get(CSRF_HEADER_NAME),
    }));

    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/teams/team_eng?org_id=org_1",
        method: "PATCH",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1?org_id=org_1",
        method: "GET",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/messages?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/pause?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/continue?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/close?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/participants?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    expect(calls).toContainEqual(
      expect.objectContaining({
        url: "https://dispatch.example.test/api/v1/comms/rooms/room_1/approvals/card_1/resolve?org_id=org_1",
        method: "POST",
        csrf: "csrf_comms_1",
      }),
    );
    const resolveCall = fetchMock.mock.calls.find(([url]) =>
      String(url).includes("/approvals/card_1/resolve"),
    );
    expect(JSON.parse(String(resolveCall?.[1]?.body))).toEqual({
      approve: false,
      note: "Not yet",
    });

    await expect(client.updateTeam("../bad", {})).rejects.toThrow(TypeError);
    await expect(client.getCommsRoomDetail("../bad")).rejects.toThrow(
      TypeError,
    );
    await expect(client.pauseCommsRoom("../bad")).rejects.toThrow(TypeError);
    await expect(
      client.resolveCommsRoomApproval("room_1", "../bad", { approve: true }),
    ).rejects.toThrow(TypeError);
  });
});
