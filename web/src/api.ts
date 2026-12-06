import type { ApiEnvelope, AreaDisruption, EventDetail, EventRecord, Neighborhood, Overview, Summary } from "./types";

const API_BASE = (import.meta.env.VITE_API_BASE as string | undefined)?.replace(/\/$/, "") ?? "";
const API_KEY_STORAGE = "atlasstream.apiKey";

function readStoredKey(): string {
  try {
    return window.sessionStorage.getItem(API_KEY_STORAGE) ?? "";
  } catch {
    return "";
  }
}

let apiKey = readStoredKey();

export function getApiKey(): string {
  return apiKey;
}

export function hasApiKey(): boolean {
  return apiKey.length > 0;
}

export function setApiKey(value: string): void {
  apiKey = value.trim();
  try {
    if (apiKey) window.sessionStorage.setItem(API_KEY_STORAGE, apiKey);
    else window.sessionStorage.removeItem(API_KEY_STORAGE);
  } catch {
    // Private browsing can reject storage; the in-memory key still works.
  }
}

export function clearApiKey(): void {
  setApiKey("");
}

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(message: string, status: number, code = "api_error") {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

function buildQuery(params: Record<string, string | number | undefined | null>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === "") continue;
    search.set(key, String(value));
  }
  const encoded = search.toString();
  return encoded ? "?" + encoded : "";
}

async function request<T>(
  path: string,
  params: Record<string, string | number | undefined | null> = {},
  signal?: AbortSignal,
): Promise<ApiEnvelope<T>> {
  const headers: Record<string, string> = { Accept: "application/json" };
  if (apiKey) headers.Authorization = "Bearer " + apiKey;
  const response = await fetch(API_BASE + path + buildQuery(params), {
    headers,
    signal,
  });

  let payload: unknown = null;
  try {
    payload = await response.json();
  } catch {
    payload = null;
  }

  if (!response.ok) {
    const detail = payload as
      | { error?: { code?: string; message?: string }; request_id?: string }
      | null;
    const message =
      detail?.error?.message ??
      "Request failed with status " + response.status;
    throw new ApiError(message, response.status, detail?.error?.code ?? "api_error");
  }

  return payload as ApiEnvelope<T>;
}

export interface ListParams {
  limit?: number;
  cursor?: string;
  since?: string;
  types?: string;
}

export const api = {
  summary(window = "24h", signal?: AbortSignal): Promise<ApiEnvelope<Summary>> {
    return request<Summary>("/api/v1/metrics/summary", { window }, signal);
  },

  areas(
    params: { window?: string; limit?: number; minSeverity?: number } = {},
    signal?: AbortSignal,
  ): Promise<ApiEnvelope<AreaDisruption[]>> {
    return request<AreaDisruption[]>("/api/v1/areas/affected", {
      window: params.window ?? "24h",
      limit: params.limit ?? 8,
      min_severity: params.minSeverity ?? 1,
    }, signal);
  },

  neighborhoods(signal?: AbortSignal): Promise<ApiEnvelope<Neighborhood[]>> {
    return request<Neighborhood[]>("/api/v1/neighborhoods", {}, signal);
  },

  listEvents(params: ListParams = {}, signal?: AbortSignal): Promise<ApiEnvelope<EventRecord[]>> {
    return request<EventRecord[]>("/api/v1/events", {
      limit: params.limit ?? 100,
      cursor: params.cursor,
      since: params.since,
      types: params.types,
    }, signal);
  },

  event(id: string, signal?: AbortSignal): Promise<ApiEnvelope<EventDetail>> {
    return request<EventDetail>("/api/v1/events/" + encodeURIComponent(id), {}, signal);
  },

  overview(signal?: AbortSignal): Promise<ApiEnvelope<Overview>> {
    return request<Overview>("/api/v1/system/overview", {}, signal);
  },

  ready(signal?: AbortSignal): Promise<ApiEnvelope<{ status: string; checks: Record<string, string> }>> {
    return request<{ status: string; checks: Record<string, string> }>("/ready", {}, signal);
  },
};

export { API_BASE, buildQuery };
