import { useMemo, useState } from 'react';
import { Send, Layers } from 'lucide-react';
import { api } from '../../services/api';
import { SPECS, parseArgs } from '../../services/args';

export default function TaskForm({ handlers, onSubmitted }) {
  const [name, setName] = useState(handlers[0]?.name || '');
  const [text, setText] = useState('');
  const [busy, setBusy] = useState(false);
  const [serverError, setServerError] = useState(null);
  const spec = SPECS[name];
  const parsed = useMemo(() => parseArgs(name, text), [name, text]);
  const desc = handlers.find((h) => h.name === name)?.description;
  const showError = text.trim() !== '' && parsed.error;

  const run = async (fn) => { setBusy(true); setServerError(null); try { await fn(); } catch (e) { setServerError(e.message); } finally { setBusy(false); } };
  const submit = (e) => {
    e.preventDefault();
    if (parsed.error) { setServerError(parsed.error); return; }
    run(async () => { const t = await api.submit(name, parsed.args); setText(''); onSubmitted(t.task_id); });
  };
  const burst = () => run(async () => {
    const made = await Promise.all(Array.from({ length: 5 }, (_, i) => api.submit('wait_and_echo', [3, `demo task ${i + 1}`])));
    onSubmitted(made[0].task_id);
  });

  return (
    <form onSubmit={submit} className="glass p-5 space-y-4" noValidate>
      <h3 className="font-bold">Submit a task</h3>
      <div>
        <label htmlFor="task-name" className="text-xs text-mute">Handler</label>
        <select id="task-name" value={name} onChange={(e) => { setName(e.target.value); setText(''); setServerError(null); }}
          className="mt-1 w-full rounded-lg bg-bg2 border border-white/10 px-3 py-2 font-mono text-sm">
          {handlers.map((h) => <option key={h.name} value={h.name}>{h.name}</option>)}
        </select>
        {desc && <p className="mt-1 text-xs text-mute">{desc}</p>}
      </div>
      <div>
        <label htmlFor="task-args" className="text-xs text-mute">Arguments</label>
        <div className="mt-1 flex gap-2">
          <input id="task-args" value={text} onChange={(e) => { setText(e.target.value); setServerError(null); }}
            placeholder={spec?.example || '["a", 1]'} aria-invalid={!!showError} aria-describedby="args-help"
            className="w-full min-w-0 rounded-lg bg-bg2 border border-white/10 px-3 py-2 font-mono text-sm focus:outline-none focus:border-cy" />
          {spec && <button type="button" onClick={() => setText(spec.example)} className="shrink-0 text-xs px-3 rounded-lg border border-white/10 hover:border-cy/60">Example</button>}
        </div>
        <p id="args-help" className="mt-1 text-xs text-mute">{spec?.hint || 'JSON array of arguments'}</p>
        {showError && <p className="mt-1 text-xs text-red-300">{parsed.error}</p>}
      </div>
      {serverError && <p role="alert" className="text-sm text-red-300 border border-red-400/30 rounded-lg px-3 py-2">{serverError}</p>}
      <div className="flex flex-wrap gap-3">
        <button type="submit" disabled={busy || !name} className="px-5 py-2 rounded-full bg-gradient-to-r from-acc to-cy text-bg font-semibold flex items-center gap-2 disabled:opacity-50">
          <Send size={16} />{busy ? 'Submitting…' : 'Submit task'}
        </button>
        {handlers.some((h) => h.name === 'wait_and_echo') && (
          <button type="button" onClick={burst} disabled={busy} title="Submits five wait_and_echo(3) tasks so you can watch queueing"
            className="px-5 py-2 rounded-full glass flex items-center gap-2 text-sm disabled:opacity-50"><Layers size={16} />Demo: 5 slow tasks</button>
        )}
      </div>
    </form>
  );
}
