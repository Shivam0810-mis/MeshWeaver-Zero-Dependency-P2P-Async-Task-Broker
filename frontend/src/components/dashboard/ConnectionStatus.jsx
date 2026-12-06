import { API_BASE } from '../../services/api';
const MAP = {
  loading: ['Connecting…', 'bg-amber-400 animate-pulse'],
  connected: ['Backend connected', 'bg-emerald-400'],
  disconnected: ['Backend disconnected', 'bg-red-400'],
};
export default function ConnectionStatus({ state, health }) {
  const [label, dot] = MAP[state];
  return (
    <div role="status" aria-live="polite" className="glass px-4 py-2 inline-flex flex-wrap items-center gap-x-3 gap-y-1 text-sm">
      <span className="flex items-center gap-2 font-semibold"><span aria-hidden className={`h-2.5 w-2.5 rounded-full ${dot}`} />{label}</span>
      <span className="font-mono text-xs text-mute">{API_BASE}</span>
      {state === 'connected' && health && <span className="text-xs text-mute">Python {health.python}</span>}
    </div>
  );
}
