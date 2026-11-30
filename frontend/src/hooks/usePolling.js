import { useCallback, useEffect, useRef, useState } from 'react';
/** Calls fn(signal) every `interval` ms (never overlapping, paused while the tab is hidden). */
export default function usePolling(fn, { interval = 2000, enabled = true, deps = [] } = {}) {
  const [state, setState] = useState({ data: null, error: null, loading: true });
  const fnRef = useRef(fn); fnRef.current = fn;
  const [tick, setTick] = useState(0);
  useEffect(() => {
    if (!enabled) return undefined;
    let stop = false, timer, ctl;
    const run = async () => {
      if (!document.hidden) {
        ctl = new AbortController();
        try { const data = await fnRef.current(ctl.signal); if (!stop) setState({ data, error: null, loading: false }); }
        catch (e) { if (!stop && e.name !== 'AbortError') setState((s) => ({ data: s.data, error: e, loading: false })); }
      }
      if (!stop) timer = setTimeout(run, interval);
    };
    run();
    return () => { stop = true; clearTimeout(timer); ctl?.abort(); };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, interval, tick, ...deps]);
  const refresh = useCallback(() => setTick((t) => t + 1), []);
  return { ...state, refresh };
}
