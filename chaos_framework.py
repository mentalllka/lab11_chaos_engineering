import os, random, time, threading, json
from datetime import datetime
import psutil
import pandas as pd
from cloud_client import CloudDataClient


class ChaosFramework:
    def __init__(self, use_localstack=None):
        if use_localstack is None:
            use_localstack = os.getenv("BACKEND") == "localstack"
        if not use_localstack:
            from moto import mock_aws

            self.mock = mock_aws()
            self.mock.start()
        self.client = CloudDataClient(use_localstack)
        self.experiments_log = []
        self.delay = 0
        self.offline = set()
        self.probability = 0

    def log_experiment(self, kind, description, start):
        elapsed = time.monotonic() - start
        self.experiments_log.append(
            dict(
                timestamp=datetime.now().isoformat(),
                type=kind,
                description=description,
                duration=round(elapsed, 4),
                success=True,
            )
        )
        print(kind, description, round(elapsed, 3), "с")

    def network_latency(self, duration=4, latency_ms=200):
        start = time.monotonic()
        self.delay = latency_ms / 1000
        try:
            time.sleep(duration)
        finally:
            self.delay = 0
        self.log_experiment("network_latency", f"{latency_ms} ms", start)

    def service_failure(self, service_type="s3", failure_duration=4):
        start = time.monotonic()
        self.offline.add(service_type)
        try:
            time.sleep(failure_duration)
        finally:
            self.offline.remove(service_type)
        self.log_experiment("service_failure", service_type, start)

    def high_cpu_load(self, duration=4, load_percent=50):
        start = time.monotonic()
        while time.monotonic() - start < duration:
            end = time.monotonic() + load_percent / 1000
            while time.monotonic() < end:
                pass
            time.sleep((100 - load_percent) / 1000)
        self.log_experiment(
            "high_cpu_load", f"target {load_percent}% of one core", start
        )

    def memory_pressure(self, duration=4, memory_mb=32):
        start = time.monotonic()
        block = bytearray(memory_mb * 1024**2)
        rss = psutil.Process().memory_info().rss // 1024**2
        time.sleep(duration)
        del block
        self.log_experiment(
            "memory_pressure", f"+{memory_mb} MiB, RSS {rss} MiB", start
        )

    def data_corruption(self, probability=0.3, duration=4):
        start = time.monotonic()
        self.probability = probability
        try:
            time.sleep(duration)
        finally:
            self.stop_data_corruption()
        self.log_experiment("data_corruption", f"p={probability}", start)

    def stop_data_corruption(self):
        self.probability = 0

    def call(self, service, fn, *args):
        time.sleep(self.delay)
        if service in self.offline:
            raise ConnectionError(service)
        return fn(*args)

    def alter(self, df):
        result = df.copy()
        for i in result.index:
            if random.random() < self.probability:
                result.loc[i, "amount"] = -1
        return result

    def run_chaos_monkey(self, duration=240, interval=20):
        start = time.monotonic()
        rng = random.Random(81)
        tasks = [
            self.network_latency,
            self.service_failure,
            self.data_corruption,
            self.high_cpu_load,
            self.memory_pressure,
            lambda: self.service_failure("sqs"),
        ]
        count = 0
        while count * interval < duration:
            if count % len(tasks) == 0:
                rng.shuffle(tasks)
            tasks[count % len(tasks)]()
            count += 1
            time.sleep(
                max(0, start + min(duration, count * interval) - time.monotonic())
            )
        return count

    def generate_report(self):
        df = pd.DataFrame(self.experiments_log)
        stats = df.groupby("type").agg(
            count=("success", "size"),
            successful=("success", "sum"),
            mean_seconds=("duration", "mean"),
        )
        stats["success_rate"] = 100 * stats.successful / stats["count"]
        report = dict(
            timestamp=datetime.now().isoformat(),
            total_experiments=len(df),
            successful_experiments=int(df.success.sum()),
            success_rate=float(df.success.mean() * 100),
            statistics=stats.to_dict("index"),
            experiment_details=self.experiments_log,
        )
        with open("chaos_report.json", "w") as f:
            json.dump(report, f, indent=2)
        return report


if __name__ == "__main__":
    chaos = ChaosFramework()
    chaos.run_chaos_monkey(30, 5)
    print("chaos_report.json", chaos.generate_report()["total_experiments"])
