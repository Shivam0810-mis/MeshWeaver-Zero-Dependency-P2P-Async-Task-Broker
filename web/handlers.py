
"""Built-in task handlers exposed by the MeshWeaver dashboard."""

import asyncio
import math
from typing import Any

MAX_WAIT = 10


# ---------- Number validation ----------

def _num(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


# ---------- Task handlers ----------

def add_numbers(*numbers: float) -> float:
    return sum(numbers)


def multiply_numbers(*numbers: float) -> float:
    result = 1
    for number in numbers:
        result *= number
    return result


def echo(*args: Any) -> Any:
    return args[0] if len(args) == 1 else list(args)


def calculate_average(*numbers: float) -> float:
    if not numbers:
        raise ValueError("At least one number is required.")
    return sum(numbers) / len(numbers)


async def wait_and_echo(seconds: float, message: Any = "") -> Any:
    if not _num(seconds) or not 0 <= seconds <= MAX_WAIT:
        raise ValueError(
            f"Wait duration must be between 0 and {MAX_WAIT} seconds."
        )

    await asyncio.sleep(seconds)
    return message


async def generate_report(title: str, content: str) -> str:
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
    if not args or not all(_num(value) for value in args):
        raise ValueError("Expects one or more numbers.")


def _free(args):
    # Empty arguments are allowed so calculate_average
    # can demonstrate the FAILED execution path.
    if not all(_num(value) for value in args):
        raise ValueError("Expects numbers.")


def _echo(args):
    if not args:
        raise ValueError("echo expects at least one argument.")

    if not all(
        value is None or isinstance(value, (str, int, float, bool))
        for value in args
    ):
        raise ValueError("echo accepts JSON scalars only.")


def _wait(args, kwargs=None):
    kwargs = kwargs or {}

    if set(kwargs) - {"message"}:
        raise ValueError("wait_and_echo accepts only the 'message' keyword.")

    if not 1 <= len(args) <= 2:
        raise ValueError("Expects seconds and an optional message.")

    if not _num(args[0]) or not 0 <= args[0] <= MAX_WAIT:
        raise ValueError(f"Seconds must be between 0 and {MAX_WAIT}.")

    if len(args) == 2 and "message" in kwargs:
        raise ValueError(
            "message cannot be provided both positionally and by keyword."
        )

    message = args[1] if len(args) == 2 else kwargs.get("message", "")

    if not isinstance(message, str):
        raise ValueError("message must be a string.")


def _report(args, kwargs=None):
    kwargs = kwargs or {}

    if args:
        raise ValueError("generate_report accepts keyword arguments only.")

    if set(kwargs) != {"title", "content"}:
        raise ValueError(
            "generate_report requires 'title' and 'content' keywords only."
        )

    if not isinstance(kwargs["title"], str) or not kwargs["title"].strip():
        raise ValueError("title must be a non-empty string.")

    if not isinstance(kwargs["content"], str) or not kwargs["content"].strip():
        raise ValueError("content must be a non-empty string.")


# ---------- Dashboard handler registry ----------
# Format: name -> (handler, version, description)

HANDLERS = {
    "add_numbers": (
        add_numbers,
        "1.0",
        "Add supplied numbers",
    ),
    "multiply_numbers": (
        multiply_numbers,
        "1.0",
        "Multiply supplied numbers",
    ),
    "echo": (
        echo,
        "1.0",
        "Return the supplied argument(s)",
    ),
    "calculate_average": (
        calculate_average,
        "1.0",
        "Calculate the average of supplied numbers",
    ),
    "wait_and_echo": (
        wait_and_echo,
        "1.0",
        f"Wait up to {MAX_WAIT} seconds and return a message",
    ),
    "generate_report": (
        generate_report,
        "1.0",
        "Generate a formatted text report",
    ),
}


# ---------- Validator registry ----------

VALIDATORS = {
    "add_numbers": _numbers,
    "multiply_numbers": _numbers,
    "echo": _echo,
    "calculate_average": _free,
    "wait_and_echo": _wait,
    "generate_report": _report,
}


# ---------- Worker registration ----------

def register_all(worker):
    for name, (handler, _version, _description) in HANDLERS.items():
        worker.register_handler(name, handler)


# ---------- Task validation ----------

def validate(name, args, kwargs=None):
    kwargs = kwargs or {}

    if name not in HANDLERS:
        raise ValueError(
            f"Unknown task '{name}'. Available: {', '.join(HANDLERS)}"
        )

    VALIDATORS[name](args, kwargs) if name in ("wait_and_echo", "generate_report") else (
        _reject_kwargs(name, kwargs),
        VALIDATORS[name](args),
    )


def _reject_kwargs(name, kwargs):
    if kwargs:
        raise ValueError(f"{name} does not accept keyword arguments.")
