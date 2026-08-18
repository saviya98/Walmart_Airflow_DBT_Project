from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time

ws = WorkspaceClient(
    host="",
    token=""
)

job_trigger = ws.jobs.run_now(
    job_id=""
)

while True:
    job_status = ws.jobs.get_run(run_id=job_trigger.run_id)

    print(f"Job status: {job_status.state.life_cycle_state}, Result state: {job_status.state.result_state}")
    if job_status.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
        if job_status.state.result_state == RunResultState.SUCCESS:
            print("Job completed successfully.")    
            break
        else:
            raise Exception(f"Job failed with state: {job_status.state.result_state}")

    time.sleep(5)  # Wait for 5 seconds before checking the status again   

