const N=[[200,150],[80,60],[330,70],[70,240],[330,250],[200,40],[200,265]],L=[[0,1],[0,2],[0,3],[0,4],[1,5],[2,5],[3,6],[4,6],[1,3],[2,4]];
export default function NetworkGraph(){return <svg viewBox="0 0 400 300" role="img" aria-label="Animated peer-to-peer network of connected nodes" className="w-full max-w-lg mx-auto">
<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#8B5CF6"/><stop offset="1" stopColor="#22D3EE"/></linearGradient>
<filter id="glow"><feGaussianBlur stdDeviation="4" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>
{L.map(([a,b],i)=><line key={i} className="flow" style={{animationDelay:`${i*.15}s`}} x1={N[a][0]} y1={N[a][1]} x2={N[b][0]} y2={N[b][1]} stroke="url(#g)" strokeWidth="1.5" opacity=".7"/>)}
{N.map(([x,y],i)=><g key={i} filter="url(#glow)"><circle className="pulse" style={{animationDelay:`${i*.3}s`}} cx={x} cy={y} r={i?11:17} fill="#151D32" stroke="url(#g)" strokeWidth="2"/><circle cx={x} cy={y} r={i?3:5} fill="#22D3EE"/></g>)}</svg>}
