export default function WorkerPanel({ workers }) {
  return (
    <div className="glass p-5">
      <h3 className="font-bold">Workers</h3>
      {workers.map((w) => (
        <div key={w.peer_id} className="mt-3">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-mono text-sm text-cy">{w.peer_id}</span>
            <span className="text-xs px-2 py-0.5 rounded-full border border-cy/30 text-cy bg-white/5">{w.transport}</span>
          </div>
          <dl className="mt-3 grid grid-cols-2 sm:grid-cols-3 gap-3 text-sm">
            {[['Running', `${w.running} / ${w.max_concurrency}`], ['Assigned', w.assigned], ['Completed', w.completed], ['Failed', w.failed],
              ['Peak concurrent', w.peak_concurrent_running], ['Task timeout', `${w.task_timeout_seconds}s`]].map(([k, v]) => (
              <div key={k}><dt className="text-xs text-mute">{k}</dt><dd className="font-semibold tabular-nums">{v}</dd></div>
            ))}
          </dl>
          <p className="mt-3 text-xs text-mute">Handlers</p>
          <ul className="mt-1 flex flex-wrap gap-1.5">{w.handlers.map((h) => <li key={h} className="font-mono text-xs px-2 py-0.5 rounded bg-white/5 border border-white/10">{h}</li>)}</ul>
        </div>
      ))}
      <p className="mt-4 text-xs text-mute border-t border-white/10 pt-3">No remote peers: TCP networking is not implemented yet.</p>
    </div>
  );
}
