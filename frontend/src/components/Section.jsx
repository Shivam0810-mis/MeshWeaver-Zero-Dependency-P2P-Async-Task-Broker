import {motion,useReducedMotion} from 'framer-motion';
export default function Section({id,eyebrow,title,children}){const r=useReducedMotion();
return <section id={id} className="mx-auto max-w-6xl px-5 py-20 scroll-mt-16">
<motion.div initial={r?false:{opacity:0,y:28}} whileInView={{opacity:1,y:0}} viewport={{once:true,margin:'-80px'}} transition={{duration:.6}}>
{eyebrow&&<p className="text-cy text-sm font-semibold uppercase tracking-widest">{eyebrow}</p>}
{title&&<h2 className="mt-2 text-3xl md:text-4xl font-extrabold">{title}</h2>}<div className="mt-10">{children}</div></motion.div></section>}
