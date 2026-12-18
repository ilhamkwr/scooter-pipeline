const BASE = import.meta.env.VITE_API_BASE || "/api";

let token = localStorage.getItem("scooter_token") || "";

export function setToken(next) {
  token = next || "";
  if (token) localStorage.setItem("scooter_token", token);
  else localStorage.removeItem("scooter_token");
}

export function getToken() {
  return token;
}

export class ApiError extends Error {
  constructor(status, detail) {
    super(typeof detail === "string" ? detail : JSON.stringify(detail));
    this.status = status;
    this.detail = detail;
  }
}

function parse(text) {
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

async function req(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  if (token) headers.Authorization = `Bearer ${token}`;
  if (options.body && !(options.body instanceof FormData)) headers["Content-Type"] = "application/json";
  const res = await fetch(BASE + path, { ...options, headers });
  if (res.status === 204) return null;
  const data = parse(await res.text());
  if (!res.ok) {
    const detail = data?.detail ?? data ?? res.statusText;
    throw new ApiError(res.status, typeof detail === "string" ? detail : JSON.stringify(detail));
  }
  return data;
}

async function downloadArtifact(runId, path, filename) {
  const res = await fetch(`${BASE}/runs/${runId}/artifacts/download?path=${encodeURIComponent(path)}`, {
    headers: token ? { Authorization: `Bearer ${token}` } : {},
  });
  if (!res.ok) throw new ApiError(res.status, "download failed");
  const blob = await res.blob();
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename || path.split("/").pop() || "artifact";
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

export const api = {
  login: (email, password) => req("/auth/login", { method: "POST", body: JSON.stringify({ email, password }) }),
  pipelines: () => req("/pipelines"),
  pipeline: (id) => req(`/pipelines/${id}`),
  createPipeline: (name, spec) => req("/pipelines", { method: "POST", body: JSON.stringify({ name, spec }) }),
  saveDraft: (id, spec) => req(`/pipelines/${id}`, { method: "PUT", body: JSON.stringify(spec) }),
  validate: (id) => req(`/pipelines/${id}/validate`, { method: "POST" }),
  publish: (id) => req(`/pipelines/${id}/publish`, { method: "POST" }),
  runPipeline: (id) => req(`/pipelines/${id}/run`, { method: "POST", body: "{}" }),
  runDetail: (id) => req(`/runs/${id}`),
  pipelineRuns: (id) => req(`/pipelines/${id}/runs`),
  deletePipeline: (id) => req(`/pipelines/${id}`, { method: "DELETE" }),
  nodeLogs: (runId, nodeId) => req(`/runs/${runId}/nodes/${nodeId}/logs`),
  nodePreview: (runId, nodeId, limit = 100) => req(`/runs/${runId}/nodes/${nodeId}/preview?limit=${limit}`),
  retry: (runId) => req(`/runs/${runId}/retry`, { method: "POST" }),
  catalog: () => req("/nodes/catalog"),
  connections: () => req("/connections"),
  uploadFile: (file) => {
    const fd = new FormData();
    fd.append("file", file);
    return req("/files", { method: "POST", body: fd });
  },
  downloadArtifact,
};
