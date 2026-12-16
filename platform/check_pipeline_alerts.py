"""CP6 live stop/recovery check. Run from the Compose project directory."""
import json
import subprocess
import time
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path


def log(message):
    print(datetime.now().astimezone().isoformat(timespec="seconds"), message, flush=True)


def endpoint(service, port):
    address = subprocess.check_output(["docker", "compose", "port", service, str(port)], text=True)
    return "http://" + address.strip()


def wait_for_state(prom, up, expected, timeout):
    end = time.monotonic() + timeout
    previous = None
    while time.monotonic() < end:
        with urllib.request.urlopen(prom + "/api/v1/rules?type=alert", timeout=10) as response:
            rules = json.load(response)["data"]["groups"]
        states = {}
        for group in rules:
            for rule in group["rules"]:
                name = rule["name"]
                if name in ("PipelineStalled", "ScrapeDown"):
                    states[name] = next((a["state"] for a in rule["alerts"]
                                         if name == "PipelineStalled" or a["labels"].get("job") == "pipeline"),
                                        "inactive")
        query = urllib.parse.urlencode({"query": 'up{job="pipeline"}'})
        with urllib.request.urlopen(prom + "/api/v1/query?" + query, timeout=10) as response:
            rows = json.load(response)["data"]["result"]
        value = rows[0]["value"][1] if len(rows) == 1 else "unknown"
        state = (value, states)
        if state != previous:
            log(f"up={value} alerts={states}")
            previous = state
        if value == up and all(states.get(k) == expected for k in ("ScrapeDown", "PipelineStalled")):
            return
        time.sleep(5)
    raise RuntimeError(f"Timed out waiting for up={up}, alerts={expected}")


def heartbeat():
    token = next(line.partition("=")[2] for line in Path(".env").read_text(encoding="utf-8-sig").splitlines()
                 if line.startswith("PIPELINE_TOKEN="))
    url = endpoint("pipeline", 8000) + "/steps/bronze"
    # Two successful calls separated by a scrape give increase() two samples.
    for i in range(2):
        request = urllib.request.Request(url, data=b'{"airflow_run_id":"cp6-live-check"}',
                                         headers={"Authorization": "Bearer " + token,
                                                  "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=90) as response:
            log(f"POST /steps/bronze HTTP {response.status}, changed={json.load(response)['changed']}")
        if i == 0:
            time.sleep(15)


if __name__ == "__main__":
    prom = endpoint("prometheus", 9090)
    heartbeat()
    wait_for_state(prom, "1", "inactive", 90)
    try:
        subprocess.run(["docker", "compose", "stop", "pipeline"], check=True)
        wait_for_state(prom, "0", "firing", 18 * 60)
    finally:
        subprocess.run(["docker", "compose", "up", "-d", "--no-deps", "--wait", "pipeline"], check=True)
    heartbeat()
    wait_for_state(prom, "1", "inactive", 90)
    log("PASS: both alerts fired and resolved against the live pipeline.")
