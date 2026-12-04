class HandlerRegistry:
    def __init__(self):
        self.handlers = {}

    def register(self, task_name, function):
        if not isinstance(task_name, str):
            raise TypeError("Task name must be a string")

        if not task_name.strip():
            raise ValueError("Task name cannot be empty")

        if not callable(function):
            raise TypeError("Handler must be callable")

        self.handlers[task_name] = function

    def get_handler(self, task_name):
        if not isinstance(task_name, str):
            raise TypeError("Task name must be a string")

        if task_name not in self.handlers:
            raise ValueError("Handler not found")

        return self.handlers[task_name]