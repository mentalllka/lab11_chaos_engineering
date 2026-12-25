import time
from datetime import datetime
import pandas as pd
import matplotlib.pyplot as plt
from resilient_pipeline import ResilientDataPipeline
from chaos_framework import ChaosFramework


class ResilienceMonitor:

    def __init__(self, pipeline=None):
        self.pipeline = pipeline or ResilientDataPipeline()
        self.chaos = self.pipeline.chaos
        self.metrics = []

    def collect_metrics(self, duration=300, interval=30):
        start = time.monotonic()
        i = 0
        while i * interval < duration:
            t = time.monotonic()
            i += 1
            ok = self.pipeline.run_resilient_pipeline(True)
            elapsed = time.monotonic() - t
            try:
                errors = self.pipeline.monitor_dead_letter_queue()
            except ConnectionError:
                errors = None
            m = dict(
                timestamp=datetime.now().isoformat(),
                iteration=i,
                pipeline_success=ok,
                pipeline_duration=elapsed,
                retry_count=self.pipeline.retry_count,
                dlq_errors=errors,
                chaos_experiments=len(self.chaos.experiments_log),
            )
            print(m)
            self.metrics.append(m)
            self.pipeline.retry_count = 0
            time.sleep(max(0, start + min(duration, i * interval) - time.monotonic()))
        return self.metrics

    def generate_resilience_report(self):
        """Генерируем отчет об устойчивости"""
        if not self.metrics:
            print("❌ Нет данных для отчета")
            return None
        df = pd.DataFrame(self.metrics)
        # Расчет метрик устойчивости
        success_rate = (df["pipeline_success"].sum() / len(df)) * 100
        avg_duration = df["pipeline_duration"].mean()
        total_retries = int(df["retry_count"].sum())
        total_dlq_errors = int(df["dlq_errors"].sum())
        print("\n📊 ОТЧЕТ ОБ УСТОЙЧИВОСТИ")
        print("=" * 50)
        print(f"🎯 Успешность пайплайна: {success_rate:.1f}%")
        print(f"⏱️  Среднее время выполнения: {avg_duration:.2f}с")
        print(f"🔄 Всего retry попыток: {total_retries}")
        print(f"💀 Ошибок в DLQ: {total_dlq_errors}")
        print(f"🎲 Chaos экспериментов: {len(self.chaos.experiments_log)}")
        # Создаем визуализации
        self.create_visualizations(df)
        # Сохраняем отчет
        report = {
            "timestamp": datetime.now().isoformat(),
            "success_rate": success_rate,
            "avg_duration": avg_duration,
            "total_retries": total_retries,
            "total_dlq_errors": total_dlq_errors,
            "total_chaos_experiments": len(self.chaos.experiments_log),
            "detailed_metrics": self.metrics,
        }
        import json

        with open("resilience_report.json", "w") as f:
            json.dump(report, f, indent=2)
        print("✅ Отчет сохранен в resilience_report.json")
        return report

    def create_visualizations(self, df):
        """Создаем визуализации метрик"""
        print("📈 Создаем визуализации...")
        # 1. График успешности по итерациям
        plt.figure(figsize=(12, 8))
        plt.subplot(2, 2, 1)
        plt.plot(
            df["iteration"],
            df["pipeline_success"].cumsum() / df["iteration"],
            marker="o",
        )
        plt.title("Кумулятивная успешность пайплайна")
        plt.xlabel("Итерация")
        plt.ylabel("Успешность")
        plt.grid(True)
        # 2. График времени выполнения
        plt.subplot(2, 2, 2)
        plt.plot(df["iteration"], df["pipeline_duration"], marker="s", color="orange")
        plt.title("Время выполнения пайплайна")
        plt.xlabel("Итерация")
        plt.ylabel("Секунды")
        plt.grid(True)
        # 3. График retry попыток
        plt.subplot(2, 2, 3)
        plt.bar(df["iteration"], df["retry_count"], color="red", alpha=0.7)
        plt.title("Retry попытки по итерациям")
        plt.xlabel("Итерация")
        plt.ylabel("Количество retry")
        plt.grid(True)
        # 4. График ошибок в DLQ
        plt.subplot(2, 2, 4)
        plt.bar(df["iteration"], df["dlq_errors"], color="purple", alpha=0.7)
        plt.title("Ошибки в DLQ по итерациям")
        plt.xlabel("Итерация")
        plt.ylabel("Ошибки в DLQ")
        plt.grid(True)
        plt.tight_layout()
        plt.savefig("resilience_metrics.png", dpi=300, bbox_inches="tight")
        plt.close()
        print("✅ Визуализации сохранены в resilience_metrics.png")


if __name__ == "__main__":
    m = ResilienceMonitor()
    m.collect_metrics()
    m.generate_resilience_report()
