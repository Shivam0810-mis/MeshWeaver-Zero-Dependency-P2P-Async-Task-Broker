
"""Demo task handlers registered on the existing worker.Worker."""

import asyncio
import math

MAX_WAIT = 10


# ---------- Number validation ----------

def _num(v):
    return (
        isinstance(v, (int, float))
        and not isinstance(v, bool)
        and math.isfinite(v)
    )


# ---------- Task handlers ----------

async def add_numbers(*n):
    return sum(n)


async def multiply_numbers(*n):
    result = 1
    for x in n:
        result *= x
    return result


async def echo(*a):
    return a[0] if len(a) == 1 else list(a)


async def calculate_average(*n):
    if not n:
        raise ValueError("calculate_average needs at least one number")
    return sum(n) / len(n)


async def wait_and_echo(seconds, message=""):
    await asyncio.sleep(seconds)
    return message


# ---------- New report generation handler ----------

async def generate_report(title, content):
    report = f"""
================================
        {title}
================================

{content}

================================
       End of Report
================================
"""
    return report


# ---------- Argument validators ----------

def _numbers(args):
    if not args or not all(_num(a) for a in args):
        raise ValueError("expects one or more numbers")


def _free(args):
    # Empty arguments are allowed so calculate_average
    # can demonstrate the FAILED execution path.
    if not all(_num(a) for a in args):
        raise ValueError("expects numbers")


def _echo(args):
    if not args:
        raise ValueError("echo expects at least one argument")

    if not all(
        a is None or isinstance(a, (str, int, float, bool))
        for a in args
    ):
        raise ValueError("echo accepts JSON scalars only")


def _wait(args, kwargs=None):
    kwargs = kwargs or {}

    if set(kwargs) - {"message"}:
        raise ValueError(
            "wait_and_echo accepts only the 'message' keyword"
        )

    if not 1 <= len(args) <= 2:
        raise ValueError("expects seconds and an optional message")

    if not _num(args[0]) or not 0 <= args[0] <= MAX_WAIT:
        raise ValueError(
            f"seconds must be between 0 and {MAX_WAIT}"
        )

    if len(args) == 2 and "message" in kwargs:
        raise ValueError(
            "message cannot be provided both positionally and by keyword"
        )

    message = args[1] if len(args) == 2 else kwargs.get("message", "")

    if not isinstance(message, str):
        raise ValueError("message must be a string")


# ---------- New report validation ----------

def _report(args, kwargs=None):
    kwargs = kwargs or {}

    if args:
        raise ValueError(
            "generate_report accepts keyword arguments only"
        )

    if set(kwargs) != {"title", "content"}:
        raise ValueError(
            "generate_report requires 'title' and 'content' keywords only"
        )

    if not isinstance(kwargs["title"], str) or not kwargs["title"].strip():
        raise ValueError("title must be a non-empty string")

    if not isinstance(kwargs["content"], str) or not kwargs["content"].strip():
        raise ValueError("content must be a non-empty string")


# ---------- Handler registry ----------

HANDLERS = {
    "add_numbers": (
        add_numbers,
        _numbers,
        "Sum of numbers"
    ),

    "multiply_numbers": (
        multiply_numbers,
        _numbers,
        "Product of numbers"
    ),

    "echo": (
        echo,
        _echo,
        "Return the argument(s)"
    ),

    "calculate_average": (
        calculate_average,
        _free,
        "Average (fails if no numbers)"
    ),

    "wait_and_echo": (
        wait_and_echo,
        _wait,
        f"Wait N seconds (max {MAX_WAIT}), then echo"
    ),

    "generate_report": (
        generate_report,
        _report,
        "Generate a formatted text report"
    ),
}


# ---------- Worker registration ----------

def register_all(worker):
    for name, (fn, _, _) in HANDLERS.items():
        worker.register_handler(name, fn)


# ---------- Task validation ----------

def validate(name, args, kwargs=None):
    kwargs = kwargs or {}

    if name not in HANDLERS:
        raise ValueError(
            f"Unknown task '{name}'. Available: {', '.join(HANDLERS)}"
        )

    if name == "wait_and_echo":
        _wait(args, kwargs)

    elif name == "generate_report":
        _report(args, kwargs)

    else:
        if kwargs:
            raise ValueError(
                f"{name} does not accept keyword arguments"
            )

        HANDLERS[name][1](args)
