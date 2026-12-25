import os, threading, time
from resilience_monitor import ResilienceMonitor
from start_localstack import start_localstack, stop_localstack


def run_chaos_engineering_system():
    local = os.getenv("BACKEND") == "localstack"
    if local and not start_localstack():
        raise RuntimeError("LocalStack")
    try:
        m = ResilienceMonitor()
        if not m.pipeline.run_resilient_pipeline():
            raise RuntimeError("Baseline failed")
        thread = threading.Thread(target=m.chaos.run_chaos_monkey, args=(240, 20))
        thread.start()
        time.sleep(0.25)
        m.collect_metrics(240, 30)
        thread.join()
        print("Experiments:", m.chaos.generate_report()["total_experiments"])
        m.generate_resilience_report()
    finally:
        if local:
            stop_localstack()


if __name__ == "__main__":
    run_chaos_engineering_system()
