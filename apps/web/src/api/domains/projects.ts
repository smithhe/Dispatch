import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  assertValidRoutineId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface ProjectListParams {
  org_id?: string;
  product_id?: string;
  status?: components["schemas"]["OwnerProjectStatus"];
}

export interface ProjectsDomainClient {
  listProjects(
    params?: ProjectListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/projects", "get">>;
  createProject(
    body: JsonRequestBody<"/api/v1/projects", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/projects", "post", 201>>;
  stopProject(
    projectId: components["schemas"]["ProjectId"],
    body?: JsonRequestBody<"/api/v1/projects/{project_id}/stop", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/projects/{project_id}/stop", "post">>;
  resumeProject(
    projectId: components["schemas"]["ProjectId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/projects/{project_id}/stop", "delete">>;
  listRoutines(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/routines", "get">>;
  createRoutine(
    body: JsonRequestBody<"/api/v1/routines", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/routines", "post", 201>>;
  updateRoutine(
    routineId: string,
    body: JsonRequestBody<"/api/v1/routines/{routine_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/routines/{routine_id}", "patch">>;
}

export function createProjectsDomain(
  http: HttpTransport,
): ProjectsDomainClient {
  const { requestJson } = http;

  return {
    listProjects(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        product_id: params?.product_id,
        status: params?.status,
      });
      return requestJson(`/api/v1/projects${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createProject(body, opts) {
      return requestJson("/api/v1/projects", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async stopProject(projectId, body = {}, opts) {
      assertValidDomainId(projectId, "projectId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/projects/${encodeURIComponent(projectId)}/stop${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async resumeProject(projectId, opts) {
      assertValidDomainId(projectId, "projectId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/projects/${encodeURIComponent(projectId)}/stop${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    listRoutines(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/routines${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createRoutine(body, opts) {
      return requestJson("/api/v1/routines", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateRoutine(routineId, body, opts) {
      assertValidRoutineId(routineId);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/routines/${encodeURIComponent(routineId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
  };
}
