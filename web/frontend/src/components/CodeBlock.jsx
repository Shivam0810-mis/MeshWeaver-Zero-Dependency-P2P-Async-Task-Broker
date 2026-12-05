import {useState} from 'react';import {Copy,Check} from 'lucide-react';
export default function CodeBlock({title,code}){const [ok,setOk]=useState(false);
const copy=async()=>{try{await navigator.clipboard.writeText(code);setOk(true);setTimeout(()=>setOk(false),1800)}catch{alert('Copy failed')}};
return <div className="glass overflow-hidden"><div className="flex justify-between items-center px-4 py-2 border-b border-white/10 text-xs text-mute"><span>{title}</span>
<button onClick={copy} aria-label={`Copy ${title}`} className="flex gap-1 items-center hover:text-white">{ok?<Check size={14}/>:<Copy size={14}/>}{ok?'Copied':'Copy'}</button></div>
<pre className="p-4 overflow-x-auto font-mono text-sm text-cy"><code>{code}</code></pre></div>}
