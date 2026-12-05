const STYLE = {
  QUEUED: 'text-slate-300 border-slate-400/30', ASSIGNING: 'text-amber-300 border-amber-400/30', ASSIGNED: 'text-amber-300 border-amber-400/30',
  RETRY_WAIT: 'text-amber-300 border-amber-400/30', RUNNING: 'text-violet-300 border-acc/60', COMPLETED: 'text-emerald-300 border-emerald-400/30',
  FAILED: 'text-red-300 border-red-400/40', EXPIRED: 'text-orange-300 border-orange-400/30',
};
export default function StatusBadge({ status }) {
  return (
    <span className={`inline-flex items-center gap-1.5 text-xs px-2 py-0.5 rounded-full border bg-white/5 ${STYLE[status] || 'text-mute border-white/10'}`}>
      <span aria-hidden className={`h-1.5 w-1.5 rounded-full bg-current ${status === 'RUNNING' ? 'animate-pulse' : ''}`} />{status}
    </span>
  );
}
