import json
import os
import sys
from copy import deepcopy
from string import Template


def load_config():
    with open("config/databricks_config.json") as f:
        return json.load(f)


def render_value(value, variables):
    if isinstance(value, str):
        return Template(value).safe_substitute(variables)
    if isinstance(value, dict):
        return {key: render_value(item, variables) for key, item in value.items()}
    if isinstance(value, list):
        return [render_value(item, variables) for item in value]
    return value


def validate_config(config, environment):
    environments = config.get("environments", {})
    workflows = config.get("workflows", [])

    if environment not in environments:
        available = ", ".join(sorted(environments))
        raise ValueError(f"Unknown environment '{environment}'. Available environments: {available}")

    if not workflows:
        raise ValueError("No workflows configured in config/databricks_config.json")

    required_fields = {"name", "notebook", "node_type"}
    for workflow in workflows:
        missing = required_fields - set(workflow)
        if missing:
            raise ValueError(f"Workflow is missing required fields {sorted(missing)}: {workflow}")


def build_job_definition(wf, base_path):
    notebook_path = f"{base_path}/{wf['notebook']}"
    num_workers = wf.get("workers", 0)

    task = {
        "task_key": "main",
        "notebook_task": {
            "notebook_path": notebook_path,
            "base_parameters": wf.get("parameters", {}),
        },
        "job_cluster_key": "job_cluster"
    }

    cluster = {
        "spark_version": wf.get("spark_version", "14.3.x-scala2.12"),
        "node_type_id": wf["node_type"],
        "num_workers": num_workers,
    }

    if num_workers == 0:
        cluster["spark_conf"] = {
            "spark.databricks.cluster.profile": "singleNode",
            "spark.master": "local[*]",
        }
        cluster["custom_tags"] = {
            "ResourceClass": "SingleNode"
        }

    job = {
        "name": wf["name"],
        "tasks": [task],
        "job_clusters": [
            {
                "job_cluster_key": "job_cluster",
                "new_cluster": cluster
            }
        ]
    }

    if wf.get("tags"):
        job["tags"] = wf["tags"]

    return job


def api_call(host, token, method, path, payload=None):
    import requests

    url = f"{host}/api/2.1{path}"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    resp = requests.request(method, url, headers=headers, json=payload, timeout=60)

    if resp.status_code >= 300:
        raise Exception(f"API Error {resp.status_code}: {resp.text}")

    return resp.json() if resp.text else {}


def list_jobs(host, token):
    jobs = []
    page_token = None

    while True:
        path = "/jobs/list"
        if page_token:
            path = f"{path}?page_token={page_token}"

        response = api_call(host, token, "GET", path)
        jobs.extend(response.get("jobs", []))

        page_token = response.get("next_page_token")
        if not page_token:
            break

    return jobs


def deploy(host, token, workflows, base_path):
    existing_jobs = list_jobs(host, token)
    existing = {job["settings"]["name"]: job for job in existing_jobs}

    for wf in workflows:
        name = wf["name"]
        update = wf.get("update", True)

        payload = build_job_definition(wf, base_path)

        if name not in existing:
            api_call(host, token, "POST", "/jobs/create", payload)
            print(f"[CREATED] {name}")
            continue

        if update:
            job_id = existing[name]["job_id"]
            api_call(
                host,
                token,
                "POST",
                "/jobs/reset",
                {"job_id": job_id, "new_settings": payload}
            )
            print(f"[UPDATED] {name}")
        else:
            print(f"[SKIPPED] {name}")


if __name__ == "__main__":
    config = load_config()

    if len(sys.argv) != 4:
        raise SystemExit("Usage: python ci-cd/deploy.py <host> <token> <environment>")

    host = sys.argv[1].rstrip("/")
    token = sys.argv[2]
    environment = sys.argv[3]

    validate_config(config, environment)

    variables = {
        "environment": environment,
        "DATABRICKS_REPO_OWNER": os.getenv("DATABRICKS_REPO_OWNER", "akshit-projects@outlook.com"),
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
    }
    env_config = render_value(deepcopy(config["environments"][environment]), variables)
    variables.update(env_config)

    base_path = render_value(env_config["base_path"], variables)
    workflows = render_value(config["workflows"], variables)

    deploy(host, token, workflows, base_path)
