import os
import sys
import time
import argparse
import signal
import subprocess
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
DOCKER_DIR = REPO_ROOT / "docker"
INBOX_DIR = REPO_ROOT / "data" / "inbox"

SPARK_MASTER = "spark-master"

def run_cmd(cmd: str, cwd: str | None = None) -> None:
    print(f"\n[CMD] {cmd}")
    subprocess.run(cmd, shell=True, check=True, cwd=cwd)


def docker_up(docker_dir: str) -> None:
    run_cmd("docker compose up -d --build", cwd=docker_dir)


def wait_spark_master(docker_dir: str, timeout_sec: int = 120) -> None:
    start = time.time()
    while time.time() - start < timeout_sec:
        try:
            # lightweight check: spark-master container must respond
            run_cmd('docker compose exec spark-master bash -lc "echo ok"', cwd=docker_dir)
            return
        except subprocess.CalledProcessError:
            time.sleep(2)
    raise TimeoutError("spark-master did not become ready in time")


def init_tables(docker_dir: str) -> None:
    cmd = (
        'docker compose exec spark-master bash -lc "'
        "cd /workspace && PYTHONPATH=/workspace "
        "/opt/spark/bin/spark-submit --master spark://spark-master:7077 jobs/00_init_tables.py"
        '"'
    )
    run_cmd(cmd, cwd=docker_dir)

def run(cmd, cwd=None, env=None, check=True):
    print("\n$", " ".join(cmd))
    return subprocess.run(cmd, cwd=cwd, env=env, check=check)

def compose(cmd_args):
    return run(["docker", "compose"] + cmd_args, cwd=str(DOCKER_DIR))

def spark_submit(job_py: str, *, run_id: str = "", extra_args=None, extra_env=None):
    extra_args = extra_args or []
    extra_env = extra_env or {}

    # RUN_ID прокидываем env’ом (analytics ещё и параметром)
    env_part = ""
    if run_id:
        env_part += f"RUN_ID={run_id} "
    for k, v in extra_env.items():
        env_part += f"{k}={v} "

    inside = (
        f'cd /workspace && PYTHONPATH=/workspace '
        f'{env_part}'
        f'/opt/spark/bin/spark-submit --master spark://spark-master:7077 {job_py} '
        + " ".join(extra_args)
    )

    # -T чтобы не зависало из-за tty
    compose(["exec", "-T", SPARK_MASTER, "bash", "-lc", inside])

def start_streamlit():
    # запускаем на хосте (как ты и делал руками)
    app_path = REPO_ROOT / "out" / "app" / "app.py"
    if not app_path.exists():
        raise FileNotFoundError(f"Streamlit app not found: {app_path}")

    cmd = ["streamlit", "run", str(app_path)]
    print("\n$ " + " ".join(cmd))
    return subprocess.Popen(cmd, cwd=str(REPO_ROOT))


def start_watcher(project_root: str) -> subprocess.Popen:
    inbox = Path(project_root) / "data" / "inbox"
    done = Path(project_root) / "data" / "done"
    docker_dir = Path(project_root) / "docker"

    inbox.mkdir(parents=True, exist_ok=True)
    done.mkdir(parents=True, exist_ok=True)

    return subprocess.Popen(
        [sys.executable, "scripts/watch_inbox.py", "--inbox", str(inbox), "--done", str(done), "--docker-dir", str(docker_dir)],
        cwd=project_root,
    )

def init_system():
    # 1) поднять контейнеры
    compose(["up", "-d", "--build"])


def wait_file_stable(path: Path, checks=3, sleep_sec=1.0):
    last = -1
    for _ in range(checks):
        if not path.exists():
            return False
        size = path.stat().st_size
        if size == last and size > 0:
            # ещё чек
            time.sleep(sleep_sec)
        last = size
        time.sleep(sleep_sec)
    return path.exists() and path.stat().st_size == last and last > 0

def pipeline_run(run_id: str):
    # ingest → infer → analytics → export_metrics → export_reports
    spark_submit("jobs/01_ingest_data.py", run_id=run_id)
    spark_submit("jobs/02_ALS_model.py", run_id=run_id, extra_args=["--run-id", run_id])
    spark_submit("jobs/03_analytics.py", run_id=run_id, extra_args=["--run-id", run_id])
    spark_submit("jobs/04_export_reports.py", run_id=run_id, extra_args=["--run-id", run_id])

def main():
    INBOX_DIR.mkdir(parents=True, exist_ok=True)

    print("== Boot system ==")
    init_system()

    print("\n== Start Streamlit ==")
    st = start_streamlit()

    stopping = False

    def handle_sigint(sig, frame):
        nonlocal stopping
        stopping = True
        print("\nStopping...")

    signal.signal(signal.SIGINT, handle_sigint)
    if os.name != "nt":
        signal.signal(signal.SIGTERM, handle_sigint)

    seen = set()

    print(f"\n== Watch inbox: {INBOX_DIR} ==")
    print("Drop .csv files there. Ctrl+C to stop.\n")
    try:
        while not stopping:
            csv = sorted(INBOX_DIR.glob("*.csv"))
            for p in csv:
                key = str(p.resolve())
                if key in seen:
                    continue

                if not wait_file_stable(p):
                    continue

                seen.add(key)
                run_id = "run_" + datetime.now().strftime("%Y%m%d_%H%M%S")
                print(f"\n== NEW csv: {p.name} -> run_id={run_id} ==")
                t0 = datetime.now().strftime("%Y%m%d_%H%M%S")
                try:
                    pipeline_run(run_id)
                    print(f"== DONE run_id={run_id} ==")
                    t1 = datetime.now().strftime("%Y%m%d_%H%M%S")
                    with open("file.txt", "w", encoding="utf-8") as f:
                        f.write(f"{t0, t1}\n")
                except subprocess.CalledProcessError as e:
                    print(f"!! Pipeline failed for run_id={run_id}: {e}")
                    # чтобы не зациклиться — оставим seen, а файл уже уедет в done на ingest

            time.sleep(2.0)
    finally:
        try:
            st.terminate()
        except Exception:
            pass
if __name__ == "__main__":
    main()