import {
  ApiError,
  isErrorResponse,
  isPlainJsonObject,
  isTransientStatus,
  readErrorBody,
} from "../errors";
import {
  assertValidHeaderToken,
  resolveOptionalToken,
  type HttpTransport,
} from "../http";
import { createSseParser, type ParsedSseFrame } from "./parser";

export type ChatStreamState =
  | "connecting"
  | "open"
  | "reconnecting"
  | "closed"
  | "error";

export interface ChatStreamSubscription {
  close(): void;
}

export interface SseStreamConfig<T> {
  buildUrl: () => string;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  keepaliveTimeoutMs?: number;
  onFrame: (payload: T, frame: ParsedSseFrame) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export type OpenSseStreamFn = <T>(
  config: SseStreamConfig<T>,
) => ChatStreamSubscription;

const SSE_STABLE_OPEN_RESET_MS = 5_000;
const SSE_MAX_RETRY_MS = 30_000;
/** Three of the keepalives the server sends every 15 seconds. */
const SSE_KEEPALIVE_TIMEOUT_MS = 45_000;
/** How long a refused stream may take to say why. */
const SSE_ERROR_BODY_TIMEOUT_MS = 2_000;
/** A device waking up fires several events. A connection this recent has answered them all. */
const SSE_WAKE_COALESCE_MS = 5_000;

export function createSseStreamOpener(http: HttpTransport): OpenSseStreamFn {
  const { fetchFn, options } = http;
  /**
   * Keeps one SSE connection alive until it is closed. Lost connections are retried with
   * capped backoff, without limit by default. A connection that goes silent is replaced, and
   * the browser coming back online or the tab becoming visible skips the rest of any wait.
   *
   * Every callback may close the stream, or set off a new connection, before it returns. So
   * whatever runs after one first checks that it has not been replaced.
   */
  return function openSseStream<T>(
    config: SseStreamConfig<T>,
  ): ChatStreamSubscription {
    let closed = false;
    let activeController: AbortController | null = null;
    let activeReader: ReadableStreamDefaultReader<Uint8Array> | null = null;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;
    let stableOpenTimer: ReturnType<typeof setTimeout> | null = null;
    let keepaliveTimer: ReturnType<typeof setTimeout> | null = null;
    /** Counts the connections begun and dropped, so that each can tell it has been replaced. */
    let generation = 0;
    let lastActivityAt = 0;
    /**
     * When the current connection was begun, or opened. Zero if it was begun without a network,
     * or the network went away since.
     */
    let freshSince = 0;
    let retryCount = 0;
    let isFirstAttempt = true;

    const initialRetryMs = Math.max(50, config.initialRetryMs ?? 1_000);
    const maxRetryMs = Math.max(
      initialRetryMs,
      config.maxRetryMs ?? SSE_MAX_RETRY_MS,
    );
    const maxRetries = config.maxRetries ?? Number.POSITIVE_INFINITY;
    const keepaliveTimeoutMs =
      config.keepaliveTimeoutMs ?? SSE_KEEPALIVE_TIMEOUT_MS;

    const clearConnectionTimers = () => {
      if (stableOpenTimer !== null) {
        clearTimeout(stableOpenTimer);
        stableOpenTimer = null;
      }
      if (keepaliveTimer !== null) {
        clearTimeout(keepaliveTimer);
        keepaliveTimer = null;
      }
    };

    const setState = (state: ChatStreamState) => {
      if (!closed || state === "closed") {
        config.onStateChange?.(state);
      }
    };

    /** Ends the current attempt or wait. The `connect` call behind it returns quietly. */
    const dropConnection = () => {
      generation += 1;
      clearConnectionTimers();
      if (retryTimer !== null) {
        clearTimeout(retryTimer);
        retryTimer = null;
      }
      const readerToCancel = activeReader;
      activeReader = null;
      if (readerToCancel) {
        void readerToCancel.cancel().catch(() => {});
      }
      activeController?.abort();
      activeController = null;
    };

    const reconnectNow = () => {
      dropConnection();
      retryCount = 0;
      void connect();
    };

    const onOnline = () => {
      if (
        activeController !== null &&
        Date.now() - freshSince < SSE_WAKE_COALESCE_MS
      ) {
        // Should it fail after all, the next attempt must not wait for long.
        retryCount = 0;
        return;
      }
      reconnectNow();
    };

    const onOffline = () => {
      freshSince = 0;
    };

    const onVisibilityChange = () => {
      if (document.visibilityState !== "visible") return;
      // Timers stand still while a device sleeps, so the clock tells more than the watchdog.
      const isSilent = Date.now() - lastActivityAt > keepaliveTimeoutMs / 2;
      if (activeController === null || isSilent) {
        reconnectNow();
      }
    };

    const close = () => {
      if (closed) return;
      closed = true;
      dropConnection();
      if (typeof window !== "undefined") {
        window.removeEventListener("online", onOnline);
        window.removeEventListener("offline", onOffline);
        document.removeEventListener("visibilitychange", onVisibilityChange);
      }
      config.signal?.removeEventListener("abort", close);
      setState("closed");
    };

    if (config.signal?.aborted) {
      close();
      return { close };
    }
    config.signal?.addEventListener("abort", close, { once: true });
    if (typeof window !== "undefined") {
      window.addEventListener("online", onOnline);
      window.addEventListener("offline", onOffline);
      document.addEventListener("visibilitychange", onVisibilityChange);
    }

    const scheduleReconnect = (err: unknown) => {
      clearConnectionTimers();
      if (closed) return;
      const attempt = generation;
      const isReplaced = () => closed || generation !== attempt;
      config.onError?.(err);
      if (isReplaced()) return;
      if (retryCount >= maxRetries) {
        setState("error");
        return;
      }
      const baseDelay = Math.min(
        maxRetryMs,
        initialRetryMs * Math.pow(2, retryCount),
      );
      const jitteredDelay = Math.min(
        maxRetryMs,
        Math.max(50, Math.round(baseDelay * (0.75 + Math.random() * 0.5))),
      );
      retryCount += 1;
      setState("reconnecting");
      if (isReplaced()) return;
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (!closed) {
          void connect();
        }
      }, jitteredDelay);
    };

    /** Restarts the watchdog, which replaces a connection that is open but dead. */
    const noteActivity = () => {
      lastActivityAt = Date.now();
      if (keepaliveTimer !== null) {
        clearTimeout(keepaliveTimer);
      }
      keepaliveTimer = setTimeout(() => {
        keepaliveTimer = null;
        dropConnection();
        scheduleReconnect(
          new Error(`SSE stream was silent for ${keepaliveTimeoutMs}ms.`),
        );
      }, keepaliveTimeoutMs);
    };

    const connect = async () => {
      if (closed) return;
      generation += 1;
      const attempt = generation;
      const isStale = () => closed || generation !== attempt;
      const controller = new AbortController();
      activeController = controller;
      freshSince = globalThis.navigator?.onLine === false ? 0 : Date.now();
      noteActivity();
      const state = isFirstAttempt ? "connecting" : "reconnecting";
      isFirstAttempt = false;
      setState(state);

      try {
        if (isStale()) {
          return;
        }
        // Keep headers strictly within the backend CORS allowlist (Accept + optional Authorization).
        const headers = new Headers({
          Accept: "text/event-stream",
        });
        const bearer = await resolveOptionalToken(options.getBearerToken);
        if (isStale()) {
          return;
        }
        if (bearer !== undefined) {
          headers.set(
            "Authorization",
            `Bearer ${assertValidHeaderToken(bearer, "bearer")}`,
          );
        }
        const isCookieAuth = bearer === undefined;
        const credentials: RequestCredentials = isCookieAuth
          ? (options.credentials ?? "include")
          : "omit";

        const url = config.buildUrl();
        const response = await fetchFn(url, {
          method: "GET",
          headers,
          cache: "no-store",
          credentials,
          signal: controller.signal,
        });

        if (isStale()) {
          return;
        }

        if (!response.ok) {
          // The status alone decides what happens next. Its body only explains it, so neither
          // the watchdog nor a body that never ends may turn a final answer into a retry.
          const isFinal = !isTransientStatus(response.status);
          clearConnectionTimers();
          const parsedError = await readErrorBody(
            response,
            SSE_ERROR_BODY_TIMEOUT_MS,
            controller.signal,
          );
          if (isStale()) {
            return;
          }
          const apiErr = isErrorResponse(parsedError)
            ? new ApiError(
                response.status,
                parsedError.error,
                parsedError.message,
              )
            : new ApiError(
                response.status,
                "http_error",
                `Stream request to ${url} failed with HTTP ${response.status}.`,
              );
          if (!isFinal) {
            scheduleReconnect(apiErr);
            return;
          }
          config.onError?.(apiErr);
          if (!isStale()) {
            setState("error");
          }
          return;
        }

        const contentType = response.headers.get("content-type") ?? "";
        if (!contentType.toLowerCase().includes("text/event-stream")) {
          scheduleReconnect(
            new ApiError(
              response.status,
              "invalid_content_type",
              `Expected text/event-stream from ${url} but received "${contentType || "unknown"}".`,
            ),
          );
          return;
        }

        // Only reset retry backoff after a valid event frame arrives or the stream stays open >= 5s.
        freshSince = Date.now();
        noteActivity();
        stableOpenTimer = setTimeout(() => {
          stableOpenTimer = null;
          retryCount = 0;
        }, SSE_STABLE_OPEN_RESET_MS);

        setState("open");
        if (isStale()) {
          return;
        }
        config.onOpen?.();
        if (isStale()) {
          return;
        }

        const parser = createSseParser((frame) => {
          if (isStale() || !frame.data) return;
          let payload: unknown;
          try {
            payload = JSON.parse(frame.data);
          } catch {
            // Ignore malformed SSE JSON frames rather than tearing down the stream.
            return;
          }
          if (!isPlainJsonObject(payload)) {
            return;
          }
          retryCount = 0;
          try {
            config.onFrame(payload as T, frame);
          } catch (err) {
            // A bug in the handler says nothing about the stream: report it and read on.
            console.error("Stream event handler failed.", err);
            config.onError?.(err);
          }
        });

        if (!response.body) {
          const text = await response.text();
          if (!isStale()) {
            parser.push(text);
            parser.flush();
          }
        } else {
          const reader = response.body.getReader();
          activeReader = reader;
          const decoder = new TextDecoder();
          try {
            while (!isStale()) {
              const { done, value } = await reader.read();
              if (done || isStale()) break;
              noteActivity();
              parser.push(decoder.decode(value, { stream: true }));
            }
            if (!isStale()) {
              parser.push(decoder.decode());
              parser.flush();
            }
          } finally {
            if (activeReader === reader) {
              activeReader = null;
            }
            try {
              reader.releaseLock();
            } catch {
              // ignore lock release errors after cancellation
            }
          }
        }

        if (!isStale()) {
          scheduleReconnect(new Error("SSE stream closed by server."));
        }
      } catch (err) {
        if (isStale()) {
          return;
        }
        scheduleReconnect(err);
      } finally {
        // Releases a response that was never read to its end.
        controller.abort();
        // A replaced connection must leave its successor's timers alone.
        if (activeController === controller) {
          activeController = null;
          clearConnectionTimers();
        }
      }
    };

    void connect();
    return { close };
  };
}
