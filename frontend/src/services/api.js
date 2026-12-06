// Centralized API service. Shapes match web/app.py and web/service.py.
export const API_BASE = (import.meta.env?.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '');
export class ApiError extends Error { constructor(m, status) { super(m); this.status = status; } }

async function req(path, { method = 'GET', body, signal } = {}) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 8000);
  signal?.addEventListener('abort', () => ctl.abort());
  let res;
  try {
    res = await fetch(API_BASE + path, { method, signal: ctl.signal,
      headers: body ? { 'Content-Type': 'application/json' } : undefined, body: body ? JSON.stringify(body) : undefined });
  } catch (e) {
    if (signal?.aborted) throw e; // caller cancelled (unmount / refresh)
    throw new ApiError(`Cannot reach the backend at ${API_BASE}`, 0);
  } finally { clearTimeout(timer); }
  if (!res.ok) {
    let msg = `Request failed (${res.status})`;
    try { const d = (await res.json()).detail; msg = typeof d === 'string' ? d : Array.isArray(d) ? d.map((x) => x.msg).join('; ') : msg; } catch { /* keep default */ }
    throw new ApiError(msg, res.status);
  }
  return res.json();
}

export const api = {
  health: (signal) => req('/api/health', { signal }),                // {status, python, transport, worker_handlers}
  handlers: (signal) => req('/api/handlers', { signal }),            // [{name, description}]
  stats: (signal) => req('/api/dashboard/stats', { signal }),        // {total, pending, running, completed, failed, expired}
  tasks: (signal) => req('/api/tasks', { signal }),                  // [task]
  task: (id, signal) => req(`/api/tasks/${encodeURIComponent(id)}`, { signal }),
  workers: (signal) => req('/api/workers', { signal }),              // [worker]
  submit: (task_name, args) => req('/api/tasks', { method: 'POST', body: { task_name, args } }), // 202 -> task
};
