export const DEFAULT_API_PROXY_TARGET = "http://127.0.0.1:8080";

/**
 * Resolves the Vite dev-server `/api` and `/healthz` proxy target from
 * `DISPATCH_SERVER_URL` or `VITE_API_PROXY_TARGET` without repurposing `VITE_API_BASE_URL`.
 */
export function resolveDevProxyTarget(
  env: Record<string, string | undefined>,
): string {
  const configured =
    env.DISPATCH_SERVER_URL?.trim() || env.VITE_API_PROXY_TARGET?.trim();
  return configured || DEFAULT_API_PROXY_TARGET;
}
