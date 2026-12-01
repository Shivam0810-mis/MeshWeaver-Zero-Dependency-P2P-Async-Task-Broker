import {useEffect,useState} from 'react';import {ArrowUp} from 'lucide-react';import Navbar from './components/Navbar';import Hero from './sections/Hero';
import * as S from './sections/Content';
import Dashboard from './sections/Dashboard';
export default function App(){const [t,setT]=useState(false);useEffect(()=>{const f=()=>setT(scrollY>600);addEventListener('scroll',f,{passive:true});return()=>removeEventListener('scroll',f)},[]);
return <><Navbar/><main><Hero/><S.About/><S.ProblemSolution/><S.Features/><S.HowItWorks/><S.Architecture/><S.Technology/><Dashboard/><S.GettingStarted/><S.UseCases/><S.Team/><S.CTA/></main><S.Footer/>
{t&&<button aria-label="Back to top" onClick={()=>scrollTo({top:0,behavior:'smooth'})} className="fixed bottom-6 right-6 p-3 rounded-full bg-acc shadow-lg"><ArrowUp/></button>}</>}



