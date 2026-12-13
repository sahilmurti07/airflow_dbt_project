
from databricks.sdk import WorkspaceClient
import time
import os

ws = WorkspaceClient(
    host=os.environ["DATABRICKS_HOST"],
    token=os.environ["DATABRICKS_TOKEN"],
)
job_trigger = ws.jobs.run_now(job_id=565619473391434)

while True:
    job_status = ws.jobs.get_run(run_id=job_trigger.run_id)
    if job_status.state.life_cycle_state in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
        if job_status.state.result_state == "SUCCESS":
            print("Job completed successfully.")
            break    
        else:
            raise Exception(f"Job failed with state: {job_status.state.result_state}")
        
    time.sleep(10)