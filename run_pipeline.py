"""One command to start the whole pipeline: producer + db-writer + processor."""
import importlib.util
import subprocess
import sys
import time

SCRIPTS = ["db_writer.py", "processor.py", "producer.py"]  # consumers first, then the producer
REQUIRED = {"confluent_kafka": "confluent-kafka", "psycopg2": "psycopg2-binary",
            "websockets": "websockets", "dotenv": "python-dotenv",
            "vaderSentiment": "vaderSentiment"}


def check_packages():
    missing = [pip for mod, pip in REQUIRED.items() if importlib.util.find_spec(mod) is None]
    if missing:
        print(f"Missing packages for this Python ({sys.executable}):\n  {', '.join(missing)}\n\n"
              "Activate your virtual environment, then install them with:\n"
              "  python -m pip install -r requirements-pipeline.txt\n")
        raise SystemExit(1)


def main():
    check_packages()
    procs = []
    try:
        for script in SCRIPTS:
            p = subprocess.Popen([sys.executable, "-u", script])
            procs.append((script, p))
            time.sleep(3)
            if p.poll() is not None:
                print(f"[run_pipeline] {script} exited with code {p.returncode}", flush=True)
                raise SystemExit(p.returncode or 1)
        print("\nPipeline running. Press Ctrl+C to stop.\n", flush=True)
        while True:
            for script, p in procs:
                if p.poll() is not None:
                    print(f"[run_pipeline] {script} exited with code {p.returncode}", flush=True)
                    raise SystemExit(p.returncode or 1)
            time.sleep(2)
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        for _, p in procs:
            if p.poll() is None:
                p.terminate()
        print("[run_pipeline] stopped", flush=True)


if __name__ == "__main__":
    main()
