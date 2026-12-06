const c={Implemented:'text-emerald-300 border-emerald-400/30','In progress':'text-amber-300 border-amber-400/30',Planned:'text-cy border-cy/30'};
export default function Badge({s}){return <span className={`text-xs px-2 py-0.5 rounded-full border bg-white/5 ${c[s]}`}>{s}</span>}
