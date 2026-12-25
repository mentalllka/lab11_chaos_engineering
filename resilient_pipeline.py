import time
import random
from datetime import datetime
import pandas as pd
from cloud_client import CloudDataClient
from chaos_framework import ChaosFramework


class ResilientDataPipeline:
    def __init__(self, use_localstack=None):
        self.chaos = ChaosFramework(use_localstack)
        self.client = self.chaos.client
        self.retry_count = 0
        self.setup_infrastructure()

    def setup_infrastructure(self):
        """Настраиваем инфраструктуру"""
        print("🏗️ Настраиваем устойчивую инфраструктуру...")
        self.raw_bucket = "resilient-raw-data"
        self.processed_bucket = "resilient-processed-data"
        self.dead_letter_queue = self.client.create_queue("dead-letter-queue")
        self.client.create_bucket(self.raw_bucket)
        self.client.create_bucket(self.processed_bucket)
        print("✅ Инфраструктура настроена")

    def generate_sample_data(self, num_records=20):
        """Генерируем тестовые данные"""
        departments = ["IT", "HR", "Finance", "Marketing"]
        data = []
        for i in range(num_records):
            record = {
                "transaction_id": f"TXN_{i+1:06d}",
                "customer_id": f"CUST_{random.randint(1000, 9999)}",
                "amount": round(random.uniform(10.0, 1000.0), 2),
                "department": random.choice(departments),
                "timestamp": datetime.now().isoformat(),
                "status": random.choice(["PENDING", "COMPLETED", "FAILED"]),
            }
            data.append(record)
        return pd.DataFrame(data)

    def upload_with_retry(self, dataframe, bucket_name, file_key, max_retries=3):
        for attempt in range(max_retries):
            if attempt:
                self.retry_count += 1
                time.sleep(2 ** (attempt - 1))
            try:
                if self.chaos.call(
                    "s3", self.client.upload_csv_to_s3, dataframe, bucket_name, file_key
                ):
                    return True
            except ConnectionError:
                pass
        self.reject("UPLOAD_FAILED", file_key, max_retries)
        return False

    def reject(self, reason, key, attempts):
        msg = dict(
            error_type=reason,
            file_key=key,
            attempts=attempts,
            timestamp=datetime.now().isoformat(),
        )
        if not self.chaos.call(
            "sqs", self.client.send_message, self.dead_letter_queue, msg
        ):
            raise RuntimeError("DLQ unavailable")

    def process_with_circuit_breaker(self, operation_func, *args, **kwargs):
        """Реализуем Circuit Breaker паттерн"""
        max_failures = 3
        reset_timeout = 30  # секунды
        if (
            hasattr(self, "circuit_breaker_failures")
            and self.circuit_breaker_failures >= max_failures
        ):
            if time.time() - getattr(self, "circuit_breaker_opened", 0) < reset_timeout:
                print("🔴 Circuit Breaker: операция заблокирована")
                return None
            else:
                # Сброс circuit breaker после timeout
                print("🟡 Circuit Breaker: пробуем сбросить...")
                self.circuit_breaker_failures = 0
        try:
            result = operation_func(*args, **kwargs)
            # Сбрасываем счетчик ошибок при успехе
            if hasattr(self, "circuit_breaker_failures"):
                self.circuit_breaker_failures = 0
            return result
        except Exception as e:
            # Увеличиваем счетчик ошибок
            if not hasattr(self, "circuit_breaker_failures"):
                self.circuit_breaker_failures = 0
            self.circuit_breaker_failures += 1
            if self.circuit_breaker_failures >= max_failures:
                self.circuit_breaker_opened = time.time()
                print("🔴 Circuit Breaker: открыт после множественных ошибок")
            print(f"❌ Ошибка в операции: {e}")
            raise

    def run_resilient_pipeline(self, enable_chaos=False):
        filename = datetime.now().strftime("%Y%m%d%H%M%S%f") + ".csv"
        data = self.generate_sample_data()
        if enable_chaos:
            data = self.chaos.alter(data)
        if not self.upload_with_retry(data, self.raw_bucket, "raw/" + filename):
            return False
        try:
            result = self.process_with_circuit_breaker(self.process_data, filename)
            if result is not None:
                return True
            reason = "CIRCUIT_OPEN"
        except Exception as exc:
            reason = str(exc)
        self.reject(reason, filename, 1)
        return False

    def process_data(self, filename):
        """Обрабатываем данные"""
        print(f"🔄 Обрабатываем данные: {filename}")
        # Скачиваем данные
        raw_data = self.chaos.call(
            "s3", self.client.download_csv_from_s3, self.raw_bucket, f"raw/{filename}"
        )
        if raw_data is None:
            raise Exception("Не удалось загрузить данные для обработки")
        # Валидируем данные
        self.validate_data(raw_data)
        # Обрабатываем данные
        processed_data = raw_data.copy()
        # Добавляем вычисляемые поля
        processed_data["amount_category"] = processed_data["amount"].apply(
            lambda x: "SMALL" if x < 100 else "MEDIUM" if x < 500 else "LARGE"
        )
        processed_data["processing_timestamp"] = datetime.now().isoformat()
        # Сохраняем обработанные данные
        success = self.chaos.call(
            "s3",
            self.client.upload_csv_to_s3,
            processed_data,
            self.processed_bucket,
            f"processed/{filename}",
        )
        if not success:
            raise Exception("Не удалось сохранить обработанные данные")
        print("✅ Данные успешно обработаны")
        return processed_data

    def validate_data(self, dataframe):
        """Валидируем данные перед обработкой"""
        print("🔍 Валидируем данные...")
        # Проверяем обязательные поля
        required_columns = ["transaction_id", "customer_id", "amount", "department"]
        for col in required_columns:
            if col not in dataframe.columns:
                raise Exception(f"Отсутствует обязательная колонка: {col}")
        # Проверяем что amount числовой и положительный
        if not pd.to_numeric(dataframe["amount"], errors="coerce").gt(0).all():
            raise Exception("Обнаружены неположительные значения amount")
        # Проверяем уникальность transaction_id
        if dataframe["transaction_id"].duplicated().any():
            raise Exception("Обнаружены дубликаты transaction_id")
        print("✅ Данные прошли валидацию")

    def monitor_dead_letter_queue(self, duration=0):
        messages = self.chaos.call(
            "sqs",
            self.client.receive_messages,
            self.dead_letter_queue,
            10,
            duration,
            True,
        )
        for msg in messages:
            print(msg["body"])
            self.client.delete_message(self.dead_letter_queue, msg["receipt_handle"])
        return len(messages)


if __name__ == "__main__":
    p = ResilientDataPipeline()
    print("Normal", p.run_resilient_pipeline())
    p.chaos.probability = 1
    print("Corrupted", p.run_resilient_pipeline(True))
    p.chaos.stop_data_corruption()
    print("DLQ", p.monitor_dead_letter_queue())
