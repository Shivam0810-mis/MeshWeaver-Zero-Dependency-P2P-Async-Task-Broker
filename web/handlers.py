"""Built-in task handlers exposed by the MeshWeaver dashboard."""

import asyncio
from typing import Any


def add_numbers(a: float, b: float) -> float:
    return a + b


def multiply_numbers(a: float, b: float) -> float:
    return a * b


def echo(message: Any) -> Any:
    return message


def calculate_average(*numbers: float) -> float:
    if not numbers:
        raise ValueError("At least one number is required.")
    return sum(numbers) / len(numbers)


async def wait_and_echo(seconds: float, message: Any) -> Any:
    if seconds < 0:
        raise ValueError("Wait duration cannot be negative.")
    await asyncio.sleep(seconds)
    return message


HANDLERS = {
    "add_numbers": (add_numbers, "1.0", "Add two numbers"),
    "multiply_numbers": (multiply_numbers, "1.0", "Multiply two numbers"),
    "echo": (echo, "1.0", "Return the supplied message"),
    "calculate_average": (
        calculate_average,
        "1.0",
        "Calculate the average of supplied numbers",
    ),
    "wait_and_echo": (
        wait_and_echo,
        "1.0",
        "Wait for a duration and return a message",
    ),
}
