// Client-side argument parsing. Mirrors the validation rules in web/handlers.py; the server stays the source of truth.
const NUM = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/;
const toks = (s) => s.split(',').map((x) => x.trim()).filter((x) => x !== '');
const isNum = (x) => NUM.test(x) && Number.isFinite(Number(x));

const numbers = (min) => (s) => {
  const t = toks(s);
  if (t.length < min) return { error: 'Enter at least one number.' };
  const bad = t.find((x) => !isNum(x));
  return bad !== undefined ? { error: `"${bad}" is not a number.` } : { args: t.map(Number) };
};
const echo = (s) => {
  const t = toks(s);
  if (!t.length) return { error: 'Enter at least one value.' };
  return { args: t.map((x) => (isNum(x) ? Number(x) : ['true', 'false', 'null'].includes(x) ? JSON.parse(x) : x.replace(/^"(.*)"$/, '$1'))) };
};
const wait = (s) => {
  const t = toks(s);
  if (!t.length || !isNum(t[0]) || Number(t[0]) < 0 || Number(t[0]) > 10) return { error: 'First value must be seconds between 0 and 10.' };
  return t.length > 1 ? { args: [Number(t[0]), t.slice(1).join(', ')] } : { args: [Number(t[0])] };
};

export const SPECS = {
  add_numbers: { hint: 'Numbers separated by commas', example: '10, 20', parse: numbers(1) },
  multiply_numbers: { hint: 'Numbers separated by commas', example: '3, 4', parse: numbers(1) },
  echo: { hint: 'One or more values (text, numbers, true/false/null)', example: 'hello', parse: echo },
  calculate_average: { hint: 'Numbers separated by commas. Leave empty to see a real FAILED task.', example: '2, 4, 6', parse: numbers(0) },
  wait_and_echo: { hint: 'Seconds (0 to 10), then an optional message', example: '3, hello', parse: wait },
};
export function parseArgs(name, text) {
  if (SPECS[name]) return SPECS[name].parse(text);
  try { const v = JSON.parse(text || '[]'); return Array.isArray(v) ? { args: v } : { error: 'Enter a JSON array.' }; }
  catch { return { error: 'Enter a valid JSON array.' }; }
}
