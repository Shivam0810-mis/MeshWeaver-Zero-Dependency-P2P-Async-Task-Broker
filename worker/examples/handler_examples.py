
import asyncio

from worker.worker import Worker


def addition(a, b):
    return a + b


def multiplication(a, b):
    return a * b


async def greeting(name):
    await asyncio.sleep(1)
    return f"Hello, {name}!"


def student_details(name, course):
    return f"{name} is studying {course}"


async def main():
    worker = Worker(
        max_concurrency=2,
        task_timeout=5,
        max_queue_size=10
    )

    worker.register_handler("addition", addition)
    worker.register_handler("multiplication", multiplication)
    worker.register_handler("greeting", greeting)
    worker.register_handler("student_details", student_details)

    print("=== MeshWeaver Worker Examples ===")

    print("Addition:", worker.execute("addition", 10, 20))

    result = await worker.execute_async("multiplication", 5, 4)
    print("Multiplication:", result)

    result = await worker.execute_async("greeting", "MeshWeaver")
    print("Greeting:", result)

    result = await worker.execute_async(
        "student_details",
        name="Divya",
        course="Python"
    )
    print("Student:", result)

    task = {
        "assignment_id": "assignment-001",
        "task_id": "task-001",
        "name": "addition",
        "args": [100, 200],
        "kwargs": {},
        "attempt_number": 1,
        "max_attempts": 3
    }

    result = await worker.dispatch(task)
    print("Dispatch result:", result.to_dict())

    print("Worker metrics:", worker.get_metrics())


if __name__ == "__main__":
    asyncio.run(main())
