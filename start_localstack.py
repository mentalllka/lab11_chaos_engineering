"""Запуск и проверка готовности локального облака."""

import subprocess
import time
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parent
ENDPOINT = "http://localhost:4566"


def compose_command():
    for command in (["docker", "compose"], ["docker-compose"]):
        try:
            result = subprocess.run(command + ["version"], capture_output=True)
            if result.returncode == 0:
                return command
        except FileNotFoundError:
            continue
    raise RuntimeError("Установите и запустите Docker Desktop с Docker Compose.")


def services_ready():
    try:
        response = requests.get(ENDPOINT + "/_localstack/health", timeout=2)
        response.raise_for_status()
        services = response.json()["services"]
        return all(
            services.get(name) in ("available", "running") for name in ("s3", "sqs")
        )
    except (requests.RequestException, ValueError, KeyError):
        return False


def start_localstack():
    if services_ready():
        print("LocalStack уже работает: S3 и SQS доступны.")
        return True
    try:
        subprocess.run(compose_command() + ["up", "-d"], cwd=ROOT, check=True)
        print("Ожидаем готовности LocalStack...")
        for _ in range(90):
            if services_ready():
                print("LocalStack успешно запущен: S3 и SQS доступны.")
                return True
            time.sleep(2)
        print("LocalStack не готов. Проверьте docker compose logs localstack.")
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"Ошибка запуска LocalStack: {error}")
    return False


def stop_localstack():
    subprocess.run(compose_command() + ["down"], cwd=ROOT, check=True)
    print("LocalStack остановлен.")


if __name__ == "__main__":
    raise SystemExit(0 if start_localstack() else 1)
