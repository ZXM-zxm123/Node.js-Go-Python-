#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time
import traceback
from typing import Dict, Optional, Tuple

import redis


class TaskExecutor:
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379):
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)

    def execute_python_script(self, script: str, timeout: int) -> Tuple[str, Optional[str]]:
        try:
            result = subprocess.run(
                [sys.executable, "-c", script],
                capture_output=True,
                text=True,
                timeout=timeout
            )
            return result.stdout, result.stderr if result.returncode != 0 else None
        except subprocess.TimeoutExpired:
            return "", "Script execution timed out"
        except Exception as e:
            return "", str(e)

    def execute_shell_script(self, script: str, timeout: int) -> Tuple[str, Optional[str]]:
        try:
            shell = os.environ.get("SHELL", "cmd.exe" if os.name == "nt" else "/bin/bash")
            result = subprocess.run(
                [shell, "-c", script],
                capture_output=True,
                text=True,
                timeout=timeout
            )
            return result.stdout, result.stderr if result.returncode != 0 else None
        except subprocess.TimeoutExpired:
            return "", "Script execution timed out"
        except Exception as e:
            return "", str(e)

    def execute_task(self, task: Dict) -> Tuple[str, Optional[str]]:
        task_type = task.get("type", "")
        script = task.get("script", "")
        timeout = task.get("timeout", 300)

        if task_type == "python":
            return self.execute_python_script(script, timeout)
        elif task_type == "shell":
            return self.execute_shell_script(script, timeout)
        else:
            return "", f"Unsupported task type: {task_type}"

    def send_status_update(self, task_id: str, status: str, output: str = "", error: str = ""):
        status_data = {
            "taskId": task_id,
            "status": status,
            "output": output,
            "error": error
        }
        self.redis_client.lpush("tasks:status", json.dumps(status_data))
        self.redis_client.lpush("tasks:result", json.dumps(status_data))

    def process_task(self, task_data: str, retry_count: int = 0) -> bool:
        try:
            task = json.loads(task_data)
            task_id = task.get("id")
            max_retries = task.get("max_retries", 3)

            self.send_status_update(task_id, "running")

            output, error = self.execute_task(task)

            if error:
                if retry_count < max_retries:
                    print(f"Task {task_id} failed, retrying ({retry_count + 1}/{max_retries})")
                    time.sleep(2 ** retry_count)
                    return self.process_task(task_data, retry_count + 1)
                else:
                    self.send_status_update(task_id, "failed", output, error)
                    return False
            else:
                self.send_status_update(task_id, "completed", output)
                return True

        except Exception as e:
            print(f"Error processing task: {e}")
            traceback.print_exc()
            return False

    def run(self):
        print("Python executor started, waiting for tasks...")
        
        while True:
            try:
                result = self.redis_client.brpop("tasks:execute", timeout=0)
                if result:
                    _, task_data = result
                    self.process_task(task_data)
            except Exception as e:
                print(f"Error in executor loop: {e}")
                time.sleep(1)


if __name__ == "__main__":
    redis_host = os.environ.get("REDIS_HOST", "localhost")
    redis_port = int(os.environ.get("REDIS_PORT", "6379"))
    
    executor = TaskExecutor(redis_host=redis_host, redis_port=redis_port)
    executor.run()