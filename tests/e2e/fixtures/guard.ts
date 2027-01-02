import type { BrowserContext, Response } from "@playwright/test";

interface ExpectedError {
  status: number;
  method: string;
  path: RegExp;
  required: boolean;
  seen: number;
}

/**
 * Records everything that should never happen in a healthy run: uncaught page errors, console
 * errors, failed requests, 4xx/5xx responses, and requests leaving the stack. A test that provokes
 * an error response has to announce it first, and that response then has to arrive.
 */
export class TrafficGuard {
  private readonly problems: string[] = [];
  private readonly expected: ExpectedError[] = [];
  private readonly allowedOrigins: Set<string>;
  private offlineExpected = false;

  constructor(context: BrowserContext, allowedOrigins: string[]) {
    this.allowedOrigins = new Set(allowedOrigins);
    context.on("weberror", (webError) => {
      const error = webError.error();
      this.problems.push(`uncaught page error: ${error.stack ?? error}`);
    });
    context.on("console", (message) => {
      // Chromium logs every error response; `onResponse` already judges those.
      if (
        message.type() === "error" &&
        !message.text().startsWith("Failed to load resource")
      ) {
        this.problems.push(`console error: ${message.text()}`);
      }
    });
    context.on("request", (request) => {
      const url = new URL(request.url());
      if (
        url.protocol.startsWith("http") &&
        !this.allowedOrigins.has(url.origin)
      ) {
        this.problems.push(`request left the stack: ${request.url()}`);
      }
    });
    context.on("requestfailed", (request) => {
      const reason = request.failure()?.errorText ?? "unknown";
      // Navigating away or unmounting a view aborts its in-flight requests and streams.
      const allowed =
        reason === "net::ERR_ABORTED" ||
        (this.offlineExpected && reason === "net::ERR_INTERNET_DISCONNECTED");
      if (!allowed) {
        this.problems.push(
          `request failed (${reason}): ${request.method()} ${request.url()}`,
        );
      }
    });
    context.on("response", (response) => this.onResponse(response));
  }

  /** For tests that cut the browser's network: requests may fail for that reason only. */
  expectOffline(): void {
    this.offlineExpected = true;
  }

  /** Allows, and requires, at least one `status` response to `method` on a matching path. */
  expectHttpError(status: number, method: string, path: RegExp): void {
    this.expected.push({ status, method, path, required: true, seen: 0 });
  }

  /** Allows such a response without requiring it, for requests whose timing is not ours. */
  allowHttpError(status: number, method: string, path: RegExp): void {
    this.expected.push({ status, method, path, required: false, seen: 0 });
  }

  assertClean(): void {
    const missing = this.expected
      .filter((rule) => rule.required && rule.seen === 0)
      .map(
        (rule) =>
          `expected a ${rule.status} from ${rule.method} ${rule.path}, got none`,
      );
    const all = [...this.problems, ...missing];
    if (all.length > 0) {
      throw new Error(`Unexpected browser activity:\n- ${all.join("\n- ")}`);
    }
  }

  private onResponse(response: Response): void {
    const status = response.status();
    if (status < 400) return;
    const method = response.request().method();
    const { pathname } = new URL(response.url());
    const matches = this.expected.filter(
      (candidate) =>
        candidate.status === status &&
        candidate.method === method &&
        candidate.path.test(pathname),
    );
    if (matches.length > 0) {
      for (const rule of matches) {
        rule.seen += 1;
      }
    } else {
      this.problems.push(`HTTP ${status}: ${method} ${response.url()}`);
    }
  }
}
