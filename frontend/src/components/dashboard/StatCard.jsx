export default function StatCard({ label, value, hint, tone = 'text-white' }) {
  return (
    <div className="glass p-4">
      <p className="text-xs uppercase tracking-wider text-mute">{label}</p>
      <p className={`mt-1 text-3xl font-extrabold tabular-nums ${tone}`}>{value}</p>
      {hint && <p className="mt-1 text-[11px] text-mute">{hint}</p>}
    </div>
  );
}
