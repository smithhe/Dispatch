import { expect, type APIResponse, type Page } from "@playwright/test";

interface MutationOptions {
  data?: unknown;
  /** Header overrides; `undefined` drops a header that would normally be sent. */
  headers?: Record<string, string | undefined>;
}

/**
 * Calls the real API as the signed-in browser does: over the cookies its own sign-in earned, with
 * the CSRF token the server hands that session. For request-level contracts and for the few
 * operations the web app has no control for.
 */
export class OwnerApi {
  constructor(
    private readonly page: Page,
    private readonly webOrigin: string,
  ) {}

  async get<T>(path: string): Promise<T> {
    const response = await this.page.request.get(`${this.webOrigin}${path}`);
    expect(response.status(), `GET ${path}`).toBe(200);
    return (await response.json()) as T;
  }

  async csrfToken(): Promise<string> {
    const body = await this.get<{ csrf_token: string }>("/api/v1/auth/csrf");
    return body.csrf_token;
  }

  async mutate(
    method: "POST" | "PATCH" | "PUT" | "DELETE",
    path: string,
    { data, headers = {} }: MutationOptions = {},
  ): Promise<APIResponse> {
    const merged = {
      Origin: this.webOrigin,
      "X-Dispatch-Csrf": await this.csrfToken(),
      ...headers,
    };
    return this.page.request.fetch(`${this.webOrigin}${path}`, {
      method,
      data,
      headers: Object.fromEntries(
        Object.entries(merged).filter(
          (entry): entry is [string, string] => entry[1] !== undefined,
        ),
      ),
    });
  }
}
