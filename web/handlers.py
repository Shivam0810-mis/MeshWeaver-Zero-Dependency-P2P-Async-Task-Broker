"""Demo task handlers registered on the existing worker.Worker (all async: no event-loop blocking)."""
import asyncio, math

MAX_WAIT = 10

def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)

async def add_numbers(*n): return sum(n)
async def multiply_numbers(*n):
    r = 1
    for x in n: r *= x
    return r
async def echo(*a): return a[0] if len(a) == 1 else list(a)
async def calculate_average(*n):
    if not n: raise ValueError("calculate_average needs at least one number")
    return sum(n) / len(n)
async def wait_and_echo(seconds, message=""):
    await asyncio.sleep(seconds)
    return message

def _numbers(args):
    if not args or not all(_num(a) for a in args): raise ValueError("expects one or more numbers")
def _free(args):  # calculate_average([]) is allowed so the FAILED path is demonstrable
    if not all(_num(a) for a in args): raise ValueError("expects numbers")
def _echo(args):
    if not args: raise ValueError("echo expects at least one argument")
    if not all(a is None or isinstance(a, (str, int, float, bool)) for a in args): raise ValueError("echo accepts JSON scalars only")
def _wait(args):
    if not 1 <= len(args) <= 2 or not _num(args[0]) or not 0 <= args[0] <= MAX_WAIT:
        raise ValueError(f"expects seconds (0-{MAX_WAIT}) and an optional message")
    if len(args) == 2 and not isinstance(args[1], str): raise ValueError("message must be a string")

HANDLERS = {
    "add_numbers": (add_numbers, _numbers, "Sum of numbers"),
    "multiply_numbers": (multiply_numbers, _numbers, "Product of numbers"),
    "echo": (echo, _echo, "Return the argument(s)"),
    "calculate_average": (calculate_average, _free, "Average (fails if no numbers)"),
    "wait_and_echo": (wait_and_echo, _wait, f"Wait N seconds (max {MAX_WAIT}), then echo"),
}

def register_all(worker):
    for name, (fn, _, _d) in HANDLERS.items(): worker.register_handler(name, fn)

def validate(name, args):
    if name not in HANDLERS: raise ValueError(f"Unknown task '{name}'. Available: {', '.join(HANDLERS)}")
    HANDLERS[name][1](args)
