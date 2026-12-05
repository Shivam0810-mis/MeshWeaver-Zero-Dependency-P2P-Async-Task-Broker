import {useState} from 'react';import {Menu,X,Github,Share2} from 'lucide-react';import {NAV,REPO_URL} from '../data/content';
export default function Navbar(){const [o,setO]=useState(false);
return <header className="sticky top-0 z-50 glass rounded-none border-x-0 border-t-0"><nav aria-label="Main" className="mx-auto max-w-6xl px-5 h-16 flex items-center justify-between">
<a href="#home" className="flex items-center gap-2 font-extrabold"><span className="p-1.5 rounded-lg bg-gradient-to-br from-acc to-cy"><Share2 size={18}/></span>MeshWeaver</a>
<ul className="hidden lg:flex gap-6 text-sm text-mute">{NAV.map(([n,h])=><li key={n}><a className="hover:text-white" href={h}>{n}</a></li>)}</ul>
<a href={REPO_URL} className="hidden lg:flex gap-2 items-center px-4 py-2 rounded-full bg-acc/20 border border-acc/50 text-sm"><Github size={16}/>GitHub</a>
<button className="lg:hidden" aria-expanded={o} aria-label="Toggle menu" onClick={()=>setO(!o)}>{o?<X/>:<Menu/>}</button></nav>
{o&&<ul className="lg:hidden px-5 pb-4 space-y-3">{[...NAV,['GitHub',REPO_URL]].map(([n,h])=><li key={n}><a onClick={()=>setO(false)} className="block py-1 text-mute" href={h}>{n}</a></li>)}</ul>}</header>}
