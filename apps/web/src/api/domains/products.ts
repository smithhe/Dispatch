import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface ProductsDomainClient {
  listProducts(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/products", "get">>;
  createProduct(
    body: JsonRequestBody<"/api/v1/products", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/products", "post", 201>>;
  updateProduct(
    productId: components["schemas"]["ProductId"],
    body: JsonRequestBody<"/api/v1/products/{product_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/products/{product_id}", "patch">>;
  updateProductPolicy(
    productId: components["schemas"]["ProductId"],
    body: JsonRequestBody<"/api/v1/products/{product_id}/policy", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/products/{product_id}/policy", "patch">>;
  getSettings(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/settings", "get">>;
  updateLinearMappings(
    teamId: components["schemas"]["TeamId"],
    body: JsonRequestBody<"/api/v1/settings/linear-mappings/{team_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/settings/linear-mappings/{team_id}", "patch">
  >;
  getModelPolicy(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/settings/model-policy", "get">>;
  updateModelPolicy(
    body: JsonRequestBody<"/api/v1/settings/model-policy", "put">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/settings/model-policy", "put">>;
}

export function createProductsDomain(
  http: HttpTransport,
): ProductsDomainClient {
  const { requestJson } = http;

  return {
    listProducts(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/products${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createProduct(body, opts) {
      return requestJson("/api/v1/products", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateProduct(productId, body, opts) {
      assertValidDomainId(productId, "productId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/products/${encodeURIComponent(productId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async updateProductPolicy(productId, body, opts) {
      assertValidDomainId(productId, "productId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/products/${encodeURIComponent(productId)}/policy${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    getSettings(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/settings${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    async updateLinearMappings(teamId, body, opts) {
      assertValidDomainId(teamId, "teamId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/settings/linear-mappings/${encodeURIComponent(teamId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    getModelPolicy(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/settings/model-policy${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    updateModelPolicy(body, opts) {
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/settings/model-policy${qs}`, {
        method: "PUT",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
  };
}
