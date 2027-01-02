import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  createDeferred,
  createSseByteStream,
  makeChatEvent,
  makeCommsEvent,
} from "../test/fakeClient";
import {
  ApiError,
  createApiClient,
  type ApiClientOptions,
  type ChatSessionStreamOptions,
  type ChatStreamState,
  type DispatchApiClient,
  type GlobalChatStreamOptions,
} from "./client";

const BASE_URL = "https://dispatch.example.test";
const CSRF_HEADER = "X-Dispatch-Csrf";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

/** A client whose requests `respond` answers, and every request it sent. */
function createTestClient(
  respond: (path: string) => Response | Promise<Response>,
  options: Omit<ApiClientOptions, "baseUrl" | "fetchImpl"> = {},
) {
  const requests: {
    method: string;
    path: string;
    headers: Headers;
    credentials?: RequestCredentials;
    body: unknown;
  }[] = [];
  const client = createApiClient({
    ...options,
    baseUrl: BASE_URL,
    fetchImpl: async (input, init) => {
      const path = String(input).slice(BASE_URL.length);
      requests.push({
        method: init?.method ?? "GET",
        path,
        headers: new Headers(init?.headers),
        credentials: init?.credentials,
        body:
          typeof init?.body === "string" ? JSON.parse(init.body) : undefined,
      });
      return respond(path);
    },
  });
  return { client, requests };
}

const MUTATIONS: {
  method: string;
  path: string;
  body?: unknown;
  send: (client: DispatchApiClient) => Promise<unknown>;
}[] = [
  {
    method: "POST",
    path: "/api/v1/tickets",
    body: { product_id: "prod_1", project_id: "proj_1", title: "Ship it" },
    send: (client) =>
      client.createTicket({
        product_id: "prod_1",
        project_id: "proj_1",
        title: "Ship it",
      }),
  },
  {
    method: "PATCH",
    path: "/api/v1/tickets/tkt_1",
    body: { title: "Ship it today" },
    send: (client) => client.updateTicket("tkt_1", { title: "Ship it today" }),
  },
  {
    method: "PUT",
    path: "/api/v1/settings/model-policy",
    body: { runtime_kind: "codex", allowed_models: ["model-a"] },
    send: (client) =>
      client.updateModelPolicy({
        runtime_kind: "codex",
        allowed_models: ["model-a"],
      }),
  },
  {
    method: "DELETE",
    path: "/api/v1/projects/proj_1/stop",
    send: (client) => client.resumeProject("proj_1"),
  },
];

describe("mutation authentication", () => {
  it.each(MUTATIONS)(
    "sends a fetched CSRF token with a cookie-authenticated $method",
    async ({ method, path, body, send }) => {
      const { client, requests } = createTestClient((requested) =>
        jsonResponse(
          requested === "/api/v1/auth/csrf" ? { csrf_token: "csrf-1" } : {},
        ),
      );

      await send(client);

      expect(requests).toHaveLength(2);
      const [csrfRequest, mutation] = requests;
      expect(csrfRequest).toMatchObject({
        method: "GET",
        path: "/api/v1/auth/csrf",
        credentials: "include",
      });
      expect(mutation).toMatchObject({ method, path, credentials: "include" });
      expect(mutation?.body).toEqual(body);
      expect(mutation?.headers.get(CSRF_HEADER)).toBe("csrf-1");
      expect(mutation?.headers.has("Authorization")).toBe(false);
    },
  );

  it.each(MUTATIONS)(
    "sends a bearer $method without cookies or a CSRF token",
    async ({ method, path, body, send }) => {
      const { client, requests } = createTestClient(() => jsonResponse({}), {
        getBearerToken: () => "token-1",
      });

      await send(client);

      expect(requests).toHaveLength(1);
      const [mutation] = requests;
      expect(mutation).toMatchObject({ method, path, credentials: "omit" });
      expect(mutation?.body).toEqual(body);
      expect(mutation?.headers.get("Authorization")).toBe("Bearer token-1");
      expect(mutation?.headers.has(CSRF_HEADER)).toBe(false);
    },
  );

  it("does not fetch a CSRF token for a read", async () => {
    const { client, requests } = createTestClient(() =>
      jsonResponse({ org_id: "org_1", products: [] }),
    );

    await client.listProducts();

    expect(requests).toHaveLength(1);
    expect(requests[0]?.headers.has(CSRF_HEADER)).toBe(false);
  });

  it("does not send the mutation when the CSRF token is refused", async () => {
    const { client, requests } = createTestClient(() =>
      jsonResponse({ error: "unauthorized", message: "Sign in first." }, 401),
    );

    await expect(
      client.updateTicket("tkt_1", { title: "Ship it" }),
    ).rejects.toMatchObject({ status: 401, code: "unauthorized" });
    expect(requests.map(({ path }) => path)).toEqual(["/api/v1/auth/csrf"]);
  });

  it("keeps the tokens of simultaneous mutations apart", async () => {
    const tokens = [1, 2, 3].map(() => createDeferred<Response>());
    let fetched = 0;
    const { client, requests } = createTestClient((path) =>
      path === "/api/v1/auth/csrf"
        ? tokens[fetched++]!.promise
        : jsonResponse({}),
    );
    const sent = () =>
      requests
        .filter(({ method }) => method === "PATCH")
        .map(({ path, headers }) => [path, headers.get(CSRF_HEADER)]);

    const [first, second, third] = ["tkt_1", "tkt_2", "tkt_3"].map((id) =>
      client.updateTicket(id, { title: "Ship it" }),
    );
    await vi.waitFor(() => expect(requests).toHaveLength(3));
    expect(sent(), "nothing is sent without a token").toEqual([]);

    // Answered out of order, and one of them refused.
    tokens[2]!.resolve(jsonResponse({ csrf_token: "csrf-3" }));
    await third;
    tokens[1]!.resolve(
      jsonResponse({ error: "unauthorized", message: "Sign in first." }, 401),
    );
    await expect(second).rejects.toMatchObject({ status: 401 });
    tokens[0]!.resolve(jsonResponse({ csrf_token: "csrf-1" }));
    await first;

    expect(sent()).toEqual([
      ["/api/v1/tickets/tkt_3", "csrf-3"],
      ["/api/v1/tickets/tkt_1", "csrf-1"],
    ]);
  });
});

describe("API errors", () => {
  it.each([
    { status: 401, error: "unauthorized", message: "Sign in first." },
    { status: 404, error: "not_found", message: "No such ticket." },
    { status: 409, error: "conflict", message: "The ticket is stopped." },
    { status: 422, error: "invalid_stage", message: "Add a blocker reason." },
    { status: 503, error: "unavailable", message: "The store is offline." },
  ])(
    "keeps the status, code, and message of a $status",
    async ({ status, error, message }) => {
      const { client } = createTestClient(() =>
        jsonResponse({ error, message }, status),
      );

      const failure = await client
        .getTicketDetail("tkt_1")
        .catch((caught: unknown) => caught);

      expect(failure).toBeInstanceOf(ApiError);
      expect(failure).toMatchObject({ status, code: error, message });
    },
  );

  it("reports the status of an error that is not JSON", async () => {
    const { client } = createTestClient(
      () => new Response("<h1>Bad gateway</h1>", { status: 502 }),
    );

    await expect(client.getTicketDetail("tkt_1")).rejects.toMatchObject({
      status: 502,
      code: "http_error",
      message: expect.stringContaining("502"),
    });
  });
});

/** Puts the retry delays of a stream under the control of the test. */
function useStreamClock(): void {
  beforeEach(() => {
    vi.useFakeTimers();
    // The middle of the jitter range leaves every retry delay as it is.
    vi.spyOn(Math, "random").mockReturnValue(0.5);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });
}

/** Lets pending reads and responses settle without reaching the next retry. */
const settle = () => vi.advanceTimersByTimeAsync(0);

/** Hides the tab for `hiddenMs`, then shows it again. */
async function hideTab(hiddenMs: number): Promise<void> {
  const visibility = vi.spyOn(document, "visibilityState", "get");
  visibility.mockReturnValue("hidden");
  document.dispatchEvent(new Event("visibilitychange"));
  await vi.advanceTimersByTimeAsync(hiddenMs);
  visibility.mockReturnValue("visible");
  document.dispatchEvent(new Event("visibilitychange"));
  await settle();
}

describe("chat session stream", () => {
  useStreamClock();

  function frame(seq: number, delta = `part ${seq}`, newline = "\n"): string {
    const event = {
      org_id: "org_1",
      session_id: "chat_1",
      seq,
      event_type: "delta_text",
      payload: { event_type: "delta_text", delta },
      created_at: "2026-12-27T18:00:00Z",
    };
    return [
      `id: ${seq}`,
      "event: delta_text",
      `data: ${JSON.stringify(event)}`,
      "",
      "",
    ].join(newline);
  }

  /** Opens a stream whose connections are answered in turn by `respond`. */
  function openStream(
    respond: (attempt: number) => Response | Promise<Response>,
    options: Partial<ChatSessionStreamOptions> = {},
  ) {
    let attempts = 0;
    const { client, requests } = createTestClient(() => respond(++attempts));
    const received: { seq: number; delta?: string }[] = [];
    const states: ChatStreamState[] = [];
    const errors: unknown[] = [];
    const subscription = client.openChatSessionStream("chat_1", {
      initialRetryMs: 1_000,
      maxRetryMs: 15_000,
      ...options,
      onEvent: (event) =>
        received.push({
          seq: event.seq,
          delta: (event.payload as { delta?: string }).delta,
        }),
      onStateChange: (state) => states.push(state),
      onError: (error) => errors.push(error),
    });
    return { subscription, requests, received, states, errors };
  }

  it("reassembles CRLF frames and multi-byte text split at every byte", async () => {
    const stream = createSseByteStream();
    const { subscription, received, states } = openStream(
      () => stream.response,
    );
    await settle();

    const bytes = new TextEncoder().encode(
      `: keepalive\r\n\r\n${frame(1, "Café 🚀", "\r\n")}${frame(2, "done", "\r\n")}`,
    );
    for (const byte of bytes) stream.push(Uint8Array.of(byte));
    await settle();

    expect(received).toEqual([
      { seq: 1, delta: "Café 🚀" },
      { seq: 2, delta: "done" },
    ]);
    expect(states).toEqual(["connecting", "open"]);
    subscription.close();
  });

  it("resumes after the last event when the server ends the stream", async () => {
    const first = createSseByteStream();
    const second = createSseByteStream();
    const { subscription, requests, received, states } = openStream(
      (attempt) => (attempt === 1 ? first.response : second.response),
      { orgId: "org_1" },
    );
    await settle();
    first.push(frame(6) + frame(7));
    first.end();
    await settle();
    expect(states).toEqual(["connecting", "open", "reconnecting"]);

    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests.map(({ path }) => path)).toEqual([
      "/api/v1/chat/sessions/chat_1/stream?org_id=org_1",
      "/api/v1/chat/sessions/chat_1/stream?org_id=org_1&since_seq=7",
    ]);

    second.push(frame(8));
    await settle();
    expect(received.map(({ seq }) => seq)).toEqual([6, 7, 8]);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("starts from the sequence the caller already has", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, received } = openStream(
      () => stream.response,
      { sinceSeq: 4 },
    );
    await settle();
    stream.push(frame(4) + frame(5));
    await settle();

    expect(requests[0]?.path).toBe(
      "/api/v1/chat/sessions/chat_1/stream?since_seq=4",
    );
    expect(received.map(({ seq }) => seq)).toEqual([5]);
    subscription.close();
  });

  it("drops events it has already delivered", async () => {
    const first = createSseByteStream();
    const second = createSseByteStream();
    const { subscription, received } = openStream((attempt) =>
      attempt === 1 ? first.response : second.response,
    );
    await settle();
    first.push(frame(1) + frame(2) + frame(2) + frame(1));
    first.end();
    await vi.advanceTimersByTimeAsync(1_000);
    second.push(frame(1) + frame(2) + frame(3));
    await settle();

    expect(received.map(({ seq }) => seq)).toEqual([1, 2, 3]);
    subscription.close();
  });

  it("doubles the wait between failed attempts up to the cap", async () => {
    const { subscription, requests } = openStream(
      () => jsonResponse({ error: "unavailable", message: "Offline." }, 503),
      { initialRetryMs: 1_000, maxRetryMs: 5_000 },
    );
    await settle();
    expect(requests).toHaveLength(1);

    let attempts = 1;
    for (const delay of [1_000, 2_000, 4_000, 5_000, 5_000]) {
      await vi.advanceTimersByTimeAsync(delay - 1);
      expect(requests).toHaveLength(attempts);
      await vi.advanceTimersByTimeAsync(1);
      attempts += 1;
      expect(requests).toHaveLength(attempts);
    }
    subscription.close();
  });

  it("starts the backoff again once an event arrives", async () => {
    const recovered = createSseByteStream();
    const { subscription, requests } = openStream((attempt) =>
      attempt === 3
        ? recovered.response
        : jsonResponse({ error: "unavailable", message: "Offline." }, 503),
    );
    // Two failures, which wait 1 and then 2 seconds.
    await vi.advanceTimersByTimeAsync(3_000);
    expect(requests).toHaveLength(3);
    recovered.push(frame(1));
    recovered.end();
    await settle();

    await vi.advanceTimersByTimeAsync(999);
    expect(requests).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(1);
    expect(requests).toHaveLength(4);
    subscription.close();
  });

  it("gives up at once when access is denied", async () => {
    const { subscription, requests, states, errors } = openStream(() =>
      jsonResponse({ error: "forbidden", message: "Not your chat." }, 403),
    );
    await vi.advanceTimersByTimeAsync(60_000);

    expect(requests).toHaveLength(1);
    expect(states).toEqual(["connecting", "error"]);
    expect(errors).toEqual([
      expect.objectContaining({
        status: 403,
        code: "forbidden",
        message: "Not your chat.",
      }),
    ]);
    subscription.close();
  });

  it("stops retrying when aborted between attempts", async () => {
    const controller = new AbortController();
    const { requests, states } = openStream(
      () => jsonResponse({ error: "unavailable", message: "Offline." }, 503),
      { signal: controller.signal },
    );
    await settle();
    expect(states.at(-1)).toBe("reconnecting");

    controller.abort();
    await vi.advanceTimersByTimeAsync(60_000);

    expect(requests).toHaveLength(1);
    expect(states.at(-1)).toBe("closed");
  });

  it("delivers nothing more once aborted while open", async () => {
    const controller = new AbortController();
    const stream = createSseByteStream();
    const { requests, received, states, errors } = openStream(
      () => stream.response,
      { signal: controller.signal },
    );
    await settle();
    stream.push(frame(1));
    await settle();

    controller.abort();
    await vi.advanceTimersByTimeAsync(60_000);

    expect(received.map(({ seq }) => seq)).toEqual([1]);
    expect(requests).toHaveLength(1);
    expect(states).toEqual(["connecting", "open", "closed"]);
    expect(errors).toEqual([]);
  });
});

const ORG_STREAMS = [
  {
    method: "openGlobalChatStream",
    path: "/api/v1/chat/stream?org_id=org_1",
    events: [
      makeChatEvent({ kind: "turn_started" }),
      makeChatEvent({ kind: "turn_completed", latest_event_seq: 2 }),
    ],
  },
  {
    method: "openCommsEventsStream",
    path: "/api/v1/comms/events/stream?org_id=org_1",
    events: [
      makeCommsEvent({ event_type: "turn_started" }),
      makeCommsEvent({ event_type: "turn_completed" }),
    ],
  },
] as const;

describe.each(ORG_STREAMS)("$method", ({ method, path, events }) => {
  useStreamClock();

  function openStream(
    respond: (attempt: number) => Response | Promise<Response>,
    options: Pick<
      GlobalChatStreamOptions,
      "maxRetries" | "keepaliveTimeoutMs" | "onOpen"
    > & {
      onEvent?: (event: unknown) => void;
      /** Called after the state or the error has been recorded. */
      onState?: (state: ChatStreamState) => void;
      onFailure?: () => void;
    } = {},
  ) {
    let attempts = 0;
    const { client, requests } = createTestClient(() => respond(++attempts));
    const received: unknown[] = [];
    const states: ChatStreamState[] = [];
    const errors: unknown[] = [];
    const { onState, onFailure, ...streamOptions } = options;
    const subscription = client[method]({
      orgId: "org_1",
      initialRetryMs: 1_000,
      onEvent: (event: unknown) => received.push(event),
      ...streamOptions,
      onStateChange: (state) => {
        states.push(state);
        onState?.(state);
      },
      onError: (error) => {
        errors.push(error);
        onFailure?.();
      },
    });
    return { subscription, requests, received, states, errors };
  }
  const frame = (event: unknown) => `data: ${JSON.stringify(event)}\n\n`;
  const refusal = (status: number) =>
    jsonResponse({ error: "refused", message: "Not now." }, status);
  /** A refusal whose headers arrive, but whose body never does. */
  const stalledRefusal = (status: number) =>
    new Response(new ReadableStream<Uint8Array>(), { status });

  it("reconnects when the server ends the stream, until it is closed", async () => {
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, received, states } = openStream(
      (attempt) => streams[attempt - 1]!.response,
    );
    await settle();
    streams[0]!.push(frame(events[0]));
    streams[0]!.end();
    await settle();
    expect(states).toEqual(["connecting", "open", "reconnecting"]);

    await vi.advanceTimersByTimeAsync(1_000);
    streams[1]!.push(frame(events[1]));
    await settle();
    expect(states.at(-1)).toBe("open");
    expect(received).toEqual(events);
    // These streams have no sequence to resume from, so every connection asks for the same.
    expect(requests.map((request) => request.path)).toEqual([path, path]);

    subscription.close();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("closed");
  });

  it.each([408, 429])("tries again after a %i", async (status) => {
    const stream = createSseByteStream();
    const { subscription, requests, states, errors } = openStream((attempt) =>
      attempt === 1 ? refusal(status) : stream.response,
    );
    await settle();
    expect(states).toEqual(["connecting", "reconnecting"]);
    expect(errors).toEqual([expect.objectContaining({ status })]);

    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it.each([400, 401, 403, 404])("gives up after a %i", async (status) => {
    const { subscription, requests, states, errors } = openStream(() =>
      refusal(status),
    );
    await vi.advanceTimersByTimeAsync(60_000);

    expect(requests).toHaveLength(1);
    expect(states).toEqual(["connecting", "error"]);
    expect(errors).toEqual([
      expect.objectContaining({ status, code: "refused" }),
    ]);
    subscription.close();
  });

  it.each([401, 403, 404])(
    "gives up after a %i whose body never ends",
    async (status) => {
      const { subscription, requests, states, errors } = openStream(
        () => stalledRefusal(status),
        // Even a watchdog that is due first must leave the answer alone.
        { keepaliveTimeoutMs: 1_000 },
      );
      await vi.advanceTimersByTimeAsync(2_000);
      expect(states).toEqual(["connecting", "error"]);

      await vi.advanceTimersByTimeAsync(10 * 60_000);
      expect(requests).toHaveLength(1);
      expect(states).toEqual(["connecting", "error"]);
      expect(errors).toEqual([
        expect.objectContaining({ status, code: "http_error" }),
      ]);
      subscription.close();
    },
  );

  it("does not wait for the body of a 503 before it tries again", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states, errors } = openStream((attempt) =>
      attempt === 1 ? stalledRefusal(503) : stream.response,
    );
    // Two seconds for the body, then the usual first wait.
    await vi.advanceTimersByTimeAsync(3_000);
    expect(errors).toEqual([expect.objectContaining({ status: 503 })]);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("says nothing more when closed while it reads a refusal", async () => {
    const { subscription, requests, states, errors } = openStream(() =>
      stalledRefusal(401),
    );
    await vi.advanceTimersByTimeAsync(1_000);
    subscription.close();
    await vi.advanceTimersByTimeAsync(60_000);

    expect(requests).toHaveLength(1);
    expect(states).toEqual(["connecting", "closed"]);
    expect(errors).toEqual([]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps trying through a long outage, never more than 30 seconds apart", async () => {
    const stream = createSseByteStream();
    let isServerUp = false;
    const { subscription, requests, states } = openStream(() =>
      isServerUp ? stream.response : refusal(503),
    );
    await vi.advanceTimersByTimeAsync(60 * 60_000);
    expect(states).not.toContain("error");
    const attemptsSoFar = requests.length;
    // An hour holds 120 waits of 30 seconds.
    expect(attemptsSoFar).toBeGreaterThan(110);
    expect(attemptsSoFar).toBeLessThan(130);

    isServerUp = true;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(requests).toHaveLength(attemptsSoFar + 1);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("still gives up where a caller limits the retries, until the network is back", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream(
      (attempt) => (attempt <= 3 ? refusal(503) : stream.response),
      { maxRetries: 2 },
    );
    await vi.advanceTimersByTimeAsync(10 * 60_000);
    expect(requests).toHaveLength(3);
    expect(states.at(-1)).toBe("error");

    window.dispatchEvent(new Event("online"));
    await settle();
    expect(requests).toHaveLength(4);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("replaces a connection that stays open but falls silent", async () => {
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, received, states, errors } = openStream(
      (attempt) => streams[attempt - 1]!.response,
    );
    await settle();
    // Keepalives carry no event, and are still a sign of life.
    for (let minute = 0; minute < 8; minute += 1) {
      await vi.advanceTimersByTimeAsync(15_000);
      streams[0]!.push(": keepalive\n\n");
      await settle();
    }
    await vi.advanceTimersByTimeAsync(44_999);
    expect(states).toEqual(["connecting", "open"]);

    await vi.advanceTimersByTimeAsync(1);
    expect(states.at(-1)).toBe("reconnecting");
    expect(errors).toEqual([
      expect.objectContaining({ message: expect.stringContaining("silent") }),
    ]);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    streams[1]!.push(frame(events[0]));
    await settle();
    expect(received).toEqual([events[0]]);
    subscription.close();
  });

  it("gives up on a request that is never answered", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream(
      (attempt) =>
        attempt === 1 ? new Promise<Response>(() => {}) : stream.response,
      { keepaliveTimeoutMs: 2_000 },
    );
    await vi.advanceTimersByTimeAsync(1_999);
    expect(states).toEqual(["connecting"]);
    await vi.advanceTimersByTimeAsync(1_001);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("lets a replaced connection end without disturbing the new one", async () => {
    const late = createDeferred<Response>();
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, received, states } = openStream(
      (attempt) => (attempt === 1 ? late.promise : streams[1]!.response),
    );
    await vi.advanceTimersByTimeAsync(10_000);
    window.dispatchEvent(new Event("online"));
    await settle();
    expect(states).toEqual(["connecting", "reconnecting", "open"]);

    late.resolve(streams[0]!.response);
    streams[0]!.push(frame(events[0]));
    await settle();
    expect(received).toEqual([]);

    // The watchdog of the new connection still runs.
    await vi.advanceTimersByTimeAsync(46_000);
    expect(requests).toHaveLength(3);
    subscription.close();
  });

  it("replaces even an open connection when the network comes back", async () => {
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, states } = openStream(
      (attempt) => streams[attempt - 1]!.response,
    );
    await vi.advanceTimersByTimeAsync(10_000);
    window.dispatchEvent(new Event("online"));
    await settle();

    expect(requests).toHaveLength(2);
    // Consumers refetch what they missed after a "reconnecting".
    expect(states).toEqual(["connecting", "open", "reconnecting", "open"]);
    subscription.close();
  });

  it.each([
    ["while it is still connecting", 0],
    ["once it is open", 1_000],
  ])(
    "answers all the events of a device waking up with one connection, %s",
    async (_when, onlineAfterMs) => {
      const streams = [createSseByteStream(), createSseByteStream()];
      const { subscription, requests, received, states } = openStream(
        (attempt) => streams[attempt - 1]!.response,
      );
      await settle();
      const visibility = vi.spyOn(document, "visibilityState", "get");
      visibility.mockReturnValue("hidden");
      await vi.advanceTimersByTimeAsync(40_000);
      visibility.mockReturnValue("visible");
      document.dispatchEvent(new Event("visibilitychange"));
      if (onlineAfterMs > 0) await vi.advanceTimersByTimeAsync(onlineAfterMs);
      window.dispatchEvent(new Event("online"));
      document.dispatchEvent(new Event("visibilitychange"));
      window.dispatchEvent(new Event("online"));
      await settle();

      expect(requests).toHaveLength(2);
      expect(states).toEqual(["connecting", "open", "reconnecting", "open"]);
      streams[1]!.push(frame(events[0]));
      await settle();
      expect(received).toEqual([events[0]]);
      subscription.close();
    },
  );

  it("replaces a connection that is older than the outage, however new it is", async () => {
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, states } = openStream(
      (attempt) => streams[attempt - 1]!.response,
    );
    await vi.advanceTimersByTimeAsync(1_000);
    window.dispatchEvent(new Event("offline"));
    window.dispatchEvent(new Event("online"));
    await settle();

    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("replaces an attempt that began without a network, however new it is", async () => {
    const stream = createSseByteStream();
    const onLine = vi.spyOn(navigator, "onLine", "get").mockReturnValue(false);
    const { subscription, requests, states } = openStream((attempt) =>
      attempt === 1 ? new Promise<Response>(() => {}) : stream.response,
    );
    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests).toHaveLength(1);

    onLine.mockReturnValue(true);
    window.dispatchEvent(new Event("online"));
    await settle();
    expect(requests).toHaveLength(2);
    expect(states).toEqual(["connecting", "reconnecting", "open"]);

    // The new attempt began with a network, so it answers what follows.
    window.dispatchEvent(new Event("online"));
    await settle();
    expect(requests).toHaveLength(2);
    subscription.close();
  });

  it("soon tries again when the connection it kept fails after all", async () => {
    const pending = createDeferred<Response>();
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream((attempt) => {
      if (attempt < 6) return refusal(503);
      return attempt === 6 ? pending.promise : stream.response;
    });
    // Attempts after 0, 1, 3, 7, 15, and 31 seconds.
    await vi.advanceTimersByTimeAsync(31_000);
    expect(requests).toHaveLength(6);

    window.dispatchEvent(new Event("online"));
    pending.reject(new TypeError("network changed"));
    await settle();
    expect(requests).toHaveLength(6);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests).toHaveLength(7);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  describe("when a callback acts on the stream itself", () => {
    const wakeUp = () => {
      window.dispatchEvent(new Event("offline"));
      window.dispatchEvent(new Event("online"));
    };
    /** Runs `action` the first time it is called. */
    const once = (action: () => void) => {
      let isDue = true;
      return () => {
        if (!isDue) return;
        isDue = false;
        action();
      };
    };

    it.each(["onFailure", "onState"] as const)(
      "keeps a single connection when %s reconnects after a failure",
      async (callback) => {
        const stream = createSseByteStream();
        const reconnect = once(wakeUp);
        const { subscription, requests, received, states } = openStream(
          (attempt) => (attempt === 1 ? refusal(503) : stream.response),
          {
            [callback]: (state?: ChatStreamState) => {
              if (callback === "onFailure" || state === "reconnecting") {
                reconnect();
              }
            },
          },
        );
        await settle();
        expect(requests).toHaveLength(2);
        expect(states.at(-1)).toBe("open");

        // No retry of the first attempt is left to replace or double the second.
        for (let waited = 0; waited < 60_000; waited += 15_000) {
          stream.push(": keepalive\n\n");
          await vi.advanceTimersByTimeAsync(15_000);
        }
        stream.push(frame(events[0]));
        await settle();
        expect(requests).toHaveLength(2);
        expect(states.at(-1)).toBe("open");
        expect(received).toEqual([events[0]]);
        subscription.close();
        expect(vi.getTimerCount()).toBe(0);
      },
    );

    it("does not report a refusal that a reconnect has replaced", async () => {
      const stream = createSseByteStream();
      const { subscription, requests, states } = openStream(
        (attempt) => (attempt === 1 ? refusal(401) : stream.response),
        { onFailure: once(wakeUp) },
      );
      await settle();

      expect(requests).toHaveLength(2);
      expect(states).toEqual(["connecting", "reconnecting", "open"]);
      subscription.close();
    });

    it.each(["onState", "onOpen"] as const)(
      "reads only the newest connection when %s reconnects on opening",
      async (callback) => {
        const streams = [createSseByteStream(), createSseByteStream()];
        const reconnect = once(wakeUp);
        const { subscription, requests, received, states } = openStream(
          (attempt) => streams[attempt - 1]!.response,
          {
            [callback]: (state?: ChatStreamState) => {
              if (callback === "onOpen" || state === "open") reconnect();
            },
          },
        );
        await settle();
        expect(requests).toHaveLength(2);
        expect(streams[0]!.response.body!.locked).toBe(false);
        expect(streams[1]!.response.body!.locked).toBe(true);

        streams[0]!.push(frame(events[0]));
        streams[1]!.push(frame(events[1]));
        await settle();
        expect(received).toEqual([events[1]]);
        expect(states.at(-1)).toBe("open");

        // The reader belongs to the new connection, so closing it ends the reading.
        subscription.close();
        await settle();
        expect(streams[1]!.response.body!.locked).toBe(false);
        expect(vi.getTimerCount()).toBe(0);
      },
    );

    it.each(["connecting", "reconnecting", "open"] as const)(
      "stays closed when it is closed on %s",
      async (closeOn) => {
        const controller = new AbortController();
        let opened = 0;
        const stream = createSseByteStream();
        const { client, requests } = createTestClient(() => {
          return requests.length === 1 && closeOn === "reconnecting"
            ? refusal(503)
            : stream.response;
        });
        const states: ChatStreamState[] = [];
        client[method]({
          orgId: "org_1",
          initialRetryMs: 1_000,
          signal: controller.signal,
          onEvent: () => {},
          onOpen: () => {
            opened += 1;
          },
          onStateChange: (state) => {
            states.push(state);
            if (state === closeOn) controller.abort();
          },
        });
        await vi.advanceTimersByTimeAsync(60_000);

        expect(requests).toHaveLength(closeOn === "connecting" ? 0 : 1);
        expect(states.slice(-2)).toEqual([closeOn, "closed"]);
        expect(opened).toBe(0);
        expect(vi.getTimerCount()).toBe(0);
      },
    );
  });

  it("does not wait out the backoff once the tab is visible again", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream((attempt) =>
      attempt < 6 ? refusal(503) : stream.response,
    );
    // Attempts after 0, 1, 3, 7, and 15 seconds; the next would be at 31.
    await vi.advanceTimersByTimeAsync(15_000);
    expect(requests).toHaveLength(5);

    await hideTab(1_000);
    expect(requests).toHaveLength(6);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("keeps a healthy connection when the tab is visible again", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream(
      () => stream.response,
    );
    await settle();
    await hideTab(15_000);
    await hideTab(1_000);

    expect(requests).toHaveLength(1);
    expect(states).toEqual(["connecting", "open"]);
    subscription.close();
  });

  it("replaces a connection that missed keepalives while the tab was hidden", async () => {
    const streams = [createSseByteStream(), createSseByteStream()];
    const { subscription, requests, states } = openStream(
      (attempt) => streams[attempt - 1]!.response,
    );
    await settle();
    await hideTab(30_000);

    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("tries again after signing in from another tab", async () => {
    const stream = createSseByteStream();
    const { subscription, requests, states } = openStream((attempt) =>
      attempt === 1 ? refusal(401) : stream.response,
    );
    await settle();
    expect(states.at(-1)).toBe("error");

    await hideTab(60_000);
    expect(requests).toHaveLength(2);
    expect(states.at(-1)).toBe("open");
    subscription.close();
  });

  it("stays closed whatever the browser reports", async () => {
    const { subscription, requests, states } = openStream(
      () => createSseByteStream().response,
    );
    await settle();
    subscription.close();
    window.dispatchEvent(new Event("online"));
    await hideTab(60_000);

    expect(requests).toHaveLength(1);
    expect(states.at(-1)).toBe("closed");
  });

  it("reports a handler that throws, and delivers the next event", async () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const bug = new TypeError("handler bug");
    const handled: unknown[] = [];
    const stream = createSseByteStream();
    const { subscription, requests, states, errors } = openStream(
      () => stream.response,
      {
        onEvent: (event) => {
          handled.push(event);
          if (handled.length === 1) throw bug;
        },
      },
    );
    await settle();
    stream.push(frame(events[0]) + frame(events[1]));
    await settle();

    expect(handled).toEqual(events);
    expect(errors).toEqual([bug]);
    expect(consoleError).toHaveBeenCalledExactlyOnceWith(
      expect.stringContaining("handler failed"),
      bug,
    );
    expect(states).toEqual(["connecting", "open"]);
    expect(requests).toHaveLength(1);
    subscription.close();
  });

  it("skips malformed JSON without a fuss", async () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const stream = createSseByteStream();
    const { subscription, received, errors } = openStream(
      () => stream.response,
    );
    await settle();
    stream.push(`data: {"kind": \n\n${frame(events[0])}`);
    await settle();

    expect(received).toEqual([events[0]]);
    expect(errors).toEqual([]);
    expect(consoleError).not.toHaveBeenCalled();
    subscription.close();
  });
});
