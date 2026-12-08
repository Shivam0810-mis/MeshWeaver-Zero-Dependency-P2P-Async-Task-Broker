import { useEffect, useState } from 'react';
import usePolling from '../../hooks/usePolling';
import { api } from '../../services/api';
import StatusBadge from './StatusBadge';

const DONE = ['COMPLETED', 'FAILED', 'EXPIRED'];
const time = (iso) => (iso ? new Date(iso).toLocaleTimeString() : '-');
const show = (v) => (typeof v === 'string' ? v : JSON.stringify(v));

function TaskDetail({ id }) {
  // Component is keyed by task id. Polling stops once the task reaches a terminal state.
  const [done, setDone] = useState(false);
  const first = usePolling((s) => api.task(id, s), { interval: 2000, enabled: !done, deps: [id] });
  const t = first.data;
  useEffect(() => { if (t && DONE.includes(t.status)) setDone(true); }, [t]);
  if (first.error && !t) return <p role="alert" className="text-sm text-red-300">{first.error.message}</p>;
  if (!t) return <p className="text-sm text-mute">Loading task…</p>;
  return (
    <div className="space-y-3 text-sm">
      <div className="flex flex-wrap items-center gap-2"><StatusBadge status={t.status} /><span className="font-mono text-xs text-mute break-all">{t.task_id}</span>{done && <span className="text-xs text-mute">(final state)</span>}</div>
      <dl className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div><dt className="text-xs text-mute">Handler</dt><dd className="font-mono">{t.name}({t.args.map(show).join(', ')})</dd></div>
        <div><dt className="text-xs text-mute">Worker</dt><dd className="font-mono">{t.worker_id || 'not assigned yet'}</dd></div>
      </dl>
      {t.status === 'COMPLETED' && <div><p className="text-xs text-mute">Result</p><pre className="mt-1 p-3 rounded-lg bg-bg2 text-emerald-300 font-mono overflow-x-auto">{JSON.stringify(t.result, null, 2)}</pre></div>}
      {t.error && <div><p className="text-xs text-mute">Error</p><pre role="alert" className="mt-1 p-3 rounded-lg bg-bg2 text-red-300 font-mono whitespace-pre-wrap">{t.error}</pre></div>}
      <div>
        <p className="text-xs text-mute">Status history (recorded by the backend)</p>
        <ol className="mt-2 space-y-1.5 border-l border-white/10 pl-4">
          {t.history.map((h, i) => (
            <li key={i} className="flex flex-wrap items-center gap-x-3 gap-y-1"><StatusBadge status={h.status} /><span className="font-mono text-xs text-mute">{new Date(h.at).toLocaleTimeString([], { hour12: false })}.{String(new Date(h.at).getMilliseconds()).padStart(3, '0')}</span>{h.note && <span className="text-xs text-mute">{h.note}</span>}</li>
          ))}
        </ol>
      </div>
    </div>
  );
}
export { TaskDetail };

export default function TaskTable({ tasks, selectedId, onSelect }) {
  if (!tasks.length) return <div className="glass p-8 text-center text-mute">No tasks yet. Submit one above to see it run.</div>;
  return (
    <div className="glass overflow-hidden">
      <ul role="list" className="divide-y divide-white/10 max-h-[26rem] overflow-y-auto">
        {tasks.map((t) => (
          <li key={t.task_id}>
            <button type="button" onClick={() => onSelect(t.task_id)} aria-pressed={t.task_id === selectedId}
              className={`w-full text-left px-4 py-3 flex flex-wrap items-center gap-x-4 gap-y-1 hover:bg-white/5 ${t.task_id === selectedId ? 'bg-acc/10' : ''}`}>
              <span className="w-28 shrink-0"><StatusBadge status={t.status} /></span>
              <span className="font-mono text-sm">{t.name}<span className="text-mute">({t.args.map(show).join(', ')})</span></span>
              <span className="ml-auto font-mono text-xs text-mute">{time(t.submitted_at)}</span>
              {(t.status === 'COMPLETED' || t.error) && (
                <span className={`basis-full text-xs font-mono truncate ${t.error ? 'text-red-300' : 'text-emerald-300'}`}>{t.error ? `Error: ${t.error}` : `Result: ${show(t.result)}`}</span>
              )}
            </button>
          </li>
        ))}
      </ul>
    </div>
  );
}
