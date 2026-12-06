
import json


class WorkerResult:
    def __init__(
        self,
        task_name,
        result=None,
        error=None,
        task_id=None,
        assignment_id=None
    ):
        self.task_name = task_name
        self.task_id = task_id
        self.assignment_id = assignment_id
        self.result = result
        self.error = error
        self.success = error is None

    def to_dict(self):
        return {
            "task_name": self.task_name,
            "task_id": self.task_id,
            "assignment_id": self.assignment_id,
            "success": self.success,
            "result": self.result,
            "error": self.error
        }

    def to_json(self):
        return json.dumps(self.to_dict())
