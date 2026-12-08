import { useRef, useState } from 'react';
import { Info, ServerCrash } from 'lucide-react';
import Section from '../components/Section';
import ConnectionStatus from '../components/dashboard/ConnectionStatus';
import StatCard from '../components/dashboard/StatCard';
import TaskForm from '../components/dashboard/TaskForm';
import TaskTable, { TaskDetail } from '../components/dashboard/TaskTable';
import WorkerPanel from '../components/dashboard/WorkerPanel';
import usePolling from '../hooks/usePolling';
import { API_BASE, api } from '../services/api';

export default function Dashboard() {
  const handlersCache = useRef(null);
  const [selected, setSelected] = useState(null);
  const { data, error, loading, refresh } = usePolling(async (s) => {
    const [health, stats, tasks, workers] = await Promise.all([api.health(s), api.stats(s), api.tasks(s), api.workers(s)]);
    if (!handlersCache.current) handlersCache.current = await api.handlers(s); // static list, fetched once
    return { health, stats, tasks, workers, handlers: handlersCache.current };
  }, { interval: 2000 });
  const state = error ? 'disconnected' : data ? 'connected' : 'loading';
  const onSubmitted = (id) => { setSelected(id); refresh(); };

  return (
    <Section id="live-demo" eyebrow="Live Demo" title="MeshWeaver Live Dashboard">
      <div className="space-y-6">
        <ConnectionStatus state={state} health={data?.health} />
        <div role="note" className="glass border-cy/30 p-4 flex gap-3 text-sm text-mute">
          <Info size={18} className="text-cy shrink-0 mt-0.5" aria-hidden />
          <p><strong className="text-white">Local execution.</strong> Tasks run inside the backend process through the real broker, dispatcher and worker, using an in-process transport.
            Distributed TCP/P2P execution between separate machines is <strong className="text-white">not implemented yet</strong>.</p>
        </div>

        {state === 'loading' && loading && (
          <div aria-busy="true" className="grid grid-cols-2 lg:grid-cols-5 gap-4">{Array.from({ length: 5 }, (_, i) => <div key={i} className="glass h-24 animate-pulse" />)}</div>
        )}
        {state === 'disconnected' && (
          <div role="alert" className="glass border-red-400/30 p-6 text-center">
            <ServerCrash className="mx-auto text-red-300" aria-hidden />
            <p className="mt-3 font-semibold">Cannot reach the MeshWeaver backend</p>
            <p className="mt-1 text-sm text-mute">{error.message}. This page retries every 2 seconds. Start it from the repo root:</p>
            <pre className="mt-3 inline-block text-left font-mono text-xs text-cy bg-bg2 rounded-lg p-3 overflow-x-auto max-w-full">python -m uvicorn web.app:app --port 8000</pre>
            <p className="mt-2 text-xs text-mute">Expected at {API_BASE}</p>
          </div>
        )}
        {state === 'connected' && (
          <>
            <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
              <StatCard label="Total" value={data.stats.total_tasks} />
              <StatCard label="Pending" value={data.stats.pending_tasks} tone="text-amber-300" hint="queued tasks" />
              <StatCard label="Running" value={data.stats.running_tasks} tone="text-violet-300" />
              <StatCard label="Completed" value={data.stats.completed_tasks} tone="text-emerald-300" />
              <StatCard label="Failed" value={data.stats.failed_tasks} tone="text-red-300" hint={data.stats.expired_tasks ? `${data.stats.expired_tasks} expired` : undefined} />
            </div>
            <div className="grid lg:grid-cols-2 gap-6">
              <TaskForm handlers={data.handlers} onSubmitted={onSubmitted} />
              <WorkerPanel workers={data.workers} />
            </div>
            <div className="grid lg:grid-cols-2 gap-6 items-start">
              <div><h3 className="font-bold mb-3">Task history</h3><TaskTable tasks={data.tasks} selectedId={selected} onSelect={setSelected} /></div>
              <div><h3 className="font-bold mb-3">Task details</h3>
                <div className="glass p-5">{selected ? <TaskDetail key={selected} id={selected} /> : <p className="text-sm text-mute">Select a task to see its result and status history.</p>}</div>
              </div>
            </div>
          </>
        )}
      </div>
    </Section>
  );
}
