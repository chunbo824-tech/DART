"""A workflow carries only a deadline. It has no ledger or desktop capability."""
from datetime import datetime
from temporalio import workflow

@workflow.defn(name="dart.windows.deadline.v1")
class Deadline:
    @workflow.run
    async def run(self, due: float) -> float:
        delay=due-workflow.now().timestamp()
        if delay>0:
            await workflow.sleep(delay)
        return due
