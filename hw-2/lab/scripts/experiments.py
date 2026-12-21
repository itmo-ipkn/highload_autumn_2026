#!/usr/bin/env python3
"""Re-runnable failure experiments for the Kafka lab.

Usage (from hw-2/lab):

    python scripts/experiments.py all      # experiments 4.1, 4.2, 4.3
    python scripts/experiments.py 1        # only the consumer kill -9
    python scripts/experiments.py 2        # only the broker outage
    python scripts/experiments.py 3        # only KEY_MODE comparison
    python scripts/experiments.py up       # bring the stack up
    python scripts/experiments.py verify   # run verify against a live stack
    python scripts/experiments.py reset    # docker compose down -v

Every experiment starts from a clean cluster and sink, waits for the
pipeline to drain, runs the CLI verifier and stores its output and the
relevant container logs under docs/experiments/.
"""

import argparse
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

LAB_DIR = Path(__file__).resolve().parents[1]
DOCS_DIR = LAB_DIR / "docs" / "experiments"
COMPOSE = ["docker", "compose"]
PRODUCERS = ["producer-1", "producer-2", "producer-3"]
CONSUMERS = ["consumer-1", "consumer-2", "consumer-3"]
BROKERS = ["kafka-1", "kafka-2", "kafka-3"]

HIGHLIGHTS = (
    "rebalance",
    "assigned",
    "revoking",
    "lost",
    "committed",
    "duplicate",
    "poison",
    "dlt",
    "delivery failed",
    "not enough replicas",
    "unknown_topic",
    "error",
    "warning",
)


def log(message):
    stamp = datetime.now().strftime("%H:%M:%S")
    print(f"[{stamp}] {message}", flush=True)


def dc(*args, env=None, timeout=300, check=True):
    full_env = os.environ.copy()
    if env:
        full_env.update({key: str(value) for key, value in env.items()})
    command = COMPOSE + [str(arg) for arg in args]
    log("$ " + " ".join(command))
    result = subprocess.run(
        command,
        cwd=LAB_DIR,
        env=full_env,
        text=True,
        capture_output=True,
        timeout=timeout,
    )
    if check and result.returncode != 0:
        sys.stderr.write(result.stdout or "")
        sys.stderr.write(result.stderr or "")
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(command)}")
    return result


def reset():
    log("resetting cluster and sink (docker compose down -v)")
    dc(
        "down",
        "-v",
        "--remove-orphans",
        "--timeout",
        "10",
        check=False,
        timeout=120,
    )


def up(overrides=None):
    overrides = overrides or {}
    log(f"starting the stack with overrides: {overrides or 'defaults'}")
    dc("up", "-d", "--build", env=overrides, timeout=900)
    wait_for_log("kafka-init", "topics ready", timeout=300)
    for producer in PRODUCERS:
        wait_for_log(producer, "started:", timeout=180)
    for consumer in CONSUMERS:
        wait_for_log(consumer, "subscribed to events", timeout=180)
    log("stack is ready")


def service_logs(service):
    result = dc("logs", "--no-color", service, check=False, timeout=60)
    return (result.stdout or "") + (result.stderr or "")


def wait_for_log(service, needle, timeout):
    log(f"waiting for '{needle}' in {service} logs")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if needle in service_logs(service):
            return
        time.sleep(2)
    raise RuntimeError(f"timed out waiting for '{needle}' in {service} logs")


def container_state(service):
    result = dc("ps", "-q", service, check=False, timeout=30)
    container_id = (result.stdout or "").strip()
    if not container_id:
        return "missing"
    inspect = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}",
            container_id,
        ],
        text=True,
        capture_output=True,
    )
    return inspect.stdout.strip() or "unknown"


def wait_healthy(services, timeout):
    log(f"waiting for healthy: {', '.join(services)}")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        states = {service: container_state(service) for service in services}
        if all(state == "healthy" for state in states.values()):
            return
        time.sleep(3)
    raise RuntimeError(f"services did not become healthy: {states}")


def stop_producers():
    log("stopping producers gracefully (SIGTERM -> flush)")
    dc("stop", *PRODUCERS, timeout=180)
    for producer in PRODUCERS:
        wait_for_log(producer, "buffered messages delivered", timeout=120)


def drain(timeout=180):
    log("waiting for the consumer group to reach zero lag")
    result = dc(
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "verify",
        "python",
        "lag.py",
        "--timeout",
        str(timeout),
        check=False,
        timeout=timeout + 60,
    )
    sys.stdout.write(result.stdout or "")
    sys.stderr.write(result.stderr or "")
    if result.returncode != 0:
        log("WARNING: the group did not fully drain before the timeout")


def save_docs(tag, text):
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    path = DOCS_DIR / f"{tag}.txt"
    path.write_text(text, encoding="utf-8")
    log(f"saved {path.relative_to(LAB_DIR)}")


def verify(tag):
    log("running verify")
    result = dc("run", "--rm", "--no-deps", "-T", "verify", check=False, timeout=180)
    output = (result.stdout or "") + (result.stderr or "")
    print(output)
    save_docs(f"{tag}-verify", output)
    return result.returncode, output


def dump_logs(tag, services=None):
    services = services or []
    args = ["logs", "--no-color", "--timestamps"] + services
    result = dc(*args, check=False, timeout=120)
    output = (result.stdout or "") + (result.stderr or "")
    save_docs(f"{tag}-logs", output)
    return output


def print_highlights(text, limit=120):
    lines = []
    for line in text.splitlines():
        lowered = line.lower()
        if any(keyword in lowered for keyword in HIGHLIGHTS):
            lines.append(line.rstrip())
    if not lines:
        print("(no notable log lines)")
        return
    for line in lines[-limit:]:
        print(line)


def banner(title):
    print("")
    print("=" * 78)
    print(title)
    print("=" * 78)


# ---------------------------------------------------------------- experiments


def experiment_1():
    banner("Experiment 4.1: kill -9 one consumer pod")
    reset()
    up({"KEY_MODE": "user_id"})
    log("letting the pipeline run for 20s")
    time.sleep(20)
    log("kill -9 consumer-1")
    dc("kill", "--signal", "SIGKILL", "consumer-1")
    time.sleep(25)
    stop_producers()
    drain()
    code, _output = verify("exp1-consumer-kill")
    dump_logs("exp1-consumer-kill")
    return code


def experiment_2():
    banner("Experiment 4.2: stop one broker, then a second one")
    reset()
    up({"KEY_MODE": "user_id"})
    log("letting the pipeline run for 20s")
    time.sleep(20)

    log("stopping kafka-3")
    dc("stop", "kafka-3", timeout=120)
    time.sleep(10)

    log("stopping kafka-2")
    dc("stop", "kafka-2", timeout=120)
    time.sleep(25)

    outage_logs = dump_logs("exp2-broker-outage")
    print("--- log samples during the outage ---")
    print_highlights(outage_logs)

    log("starting kafka-2 and kafka-3 again")
    dc("start", "kafka-2", "kafka-3", timeout=120)
    wait_healthy(["kafka-2", "kafka-3"], timeout=180)
    time.sleep(20)

    stop_producers()
    drain(timeout=240)
    code, _output = verify("exp2-broker-outage")
    dump_logs("exp2-broker-outage")
    return code


def _metric(output, name):
    match = re.search(rf"{name}\s*:\s*(\d+)", output)
    return int(match.group(1)) if match else None


def experiment_3():
    banner("Experiment 4.4: KEY_MODE=user_id vs KEY_MODE=none")

    log("run A: messages keyed by user_id")
    reset()
    up({"KEY_MODE": "user_id"})
    time.sleep(25)
    stop_producers()
    drain()
    code_a, output_a = verify("exp3-key-user_id")
    dump_logs("exp3-key-user_id")

    log("run B: no message key")
    reset()
    up({"KEY_MODE": "none"})
    time.sleep(25)
    stop_producers()
    drain()
    code_b, output_b = verify("exp3-key-none")
    dump_logs("exp3-key-none")

    print("")
    print("--- comparison ---")
    print(
        f"KEY_MODE=user_id : order violations={_metric(output_a, 'order violations')} "
        f"duplicates={_metric(output_a, 'duplicates dropped')} "
        f"gaps={_metric(output_a, 'seq gaps')}"
    )
    print(
        f"KEY_MODE=none    : order violations={_metric(output_b, 'order violations')} "
        f"duplicates={_metric(output_b, 'duplicates dropped')} "
        f"gaps={_metric(output_b, 'seq gaps')}"
    )
    return 0 if code_a == 0 and code_b == 0 else 1


EXPERIMENTS = {
    "1": experiment_1,
    "2": experiment_2,
    "3": experiment_3,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=["1", "2", "3", "all", "up", "reset", "verify", "drain"],
    )
    parser.add_argument("--key-mode", choices=["user_id", "none"], default=None)
    args = parser.parse_args()

    if args.action == "reset":
        reset()
        return 0
    if args.action == "up":
        overrides = {"KEY_MODE": args.key_mode} if args.key_mode else {}
        up(overrides)
        return 0
    if args.action == "verify":
        code, _ = verify("manual")
        return code
    if args.action == "drain":
        drain()
        return 0

    actions = ["1", "2", "3"] if args.action == "all" else [args.action]
    exit_code = 0
    for action in actions:
        exit_code = EXPERIMENTS[action]() or exit_code
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
