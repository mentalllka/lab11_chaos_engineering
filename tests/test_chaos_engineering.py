import json
import threading
import time
from unittest.mock import Mock, patch
import pytest
from resilient_pipeline import ResilientDataPipeline


@pytest.fixture
def pipeline():
    p = ResilientDataPipeline(False)
    yield p
    p.chaos.mock.stop()


def activate(fn, ready, *args):
    thread = threading.Thread(target=fn, args=args)
    thread.start()
    limit = time.monotonic() + 1
    while not ready():
        assert time.monotonic() < limit
        time.sleep(0.001)
    return thread


def test_network_latency(pipeline):
    c = pipeline.chaos
    t = activate(c.network_latency, lambda: c.delay > 0, 0.15, 50)
    start = time.monotonic()
    c.call("s3", lambda: True)
    assert time.monotonic() - start >= 0.05
    t.join()
    assert c.delay == 0


def test_service_failure(pipeline):
    c = pipeline.chaos
    for name in ["s3", "sqs"]:
        t = activate(c.service_failure, lambda: name in c.offline, name, 0.1)
        with pytest.raises(ConnectionError):
            c.call(name, lambda: True)
        t.join()
        assert c.call(name, lambda: True)


def test_data_corruption(pipeline):
    c = pipeline.chaos
    t = activate(c.data_corruption, lambda: c.probability == 1, 1, 0.4)
    assert not pipeline.run_resilient_pipeline(True)
    assert pipeline.monitor_dead_letter_queue() == 1
    assert pipeline.monitor_dead_letter_queue() == 0
    t.join()
    assert pipeline.run_resilient_pipeline(True)


def test_resilient_pipeline(pipeline):
    c = pipeline.chaos
    t = activate(c.network_latency, lambda: c.delay > 0, 0.3, 15)
    assert pipeline.run_resilient_pipeline(True)
    keys = c.client.list_bucket_files(pipeline.processed_bucket)
    df = c.client.download_csv_from_s3(pipeline.processed_bucket, keys[0])
    assert len(df) == 20 and set(df.amount_category) <= {"SMALL", "MEDIUM", "LARGE"}
    t.join()


def test_retry_mechanism(pipeline):
    data = pipeline.generate_sample_data()
    with patch.object(
        pipeline.client, "upload_csv_to_s3", side_effect=[False, False, True]
    ) as upload:
        start = time.monotonic()
        assert pipeline.upload_with_retry(data, pipeline.raw_bucket, "retry.csv")
        assert upload.call_count == 3 and pipeline.retry_count == 2
        assert time.monotonic() - start >= 3
    with patch.object(pipeline.client, "upload_csv_to_s3", return_value=False):
        assert not pipeline.upload_with_retry(data, pipeline.raw_bucket, "failed.csv")
        assert pipeline.monitor_dead_letter_queue() == 1


def test_circuit_breaker(pipeline):
    op = Mock(side_effect=RuntimeError)
    for _ in range(3):
        with pytest.raises(RuntimeError):
            pipeline.process_with_circuit_breaker(op)
    assert pipeline.process_with_circuit_breaker(op) is None
    assert op.call_count == 3
    pipeline.circuit_breaker_opened -= 31
    assert pipeline.process_with_circuit_breaker(lambda: 42) == 42
    assert pipeline.circuit_breaker_failures == 0


def test_chaos_monkey(pipeline):
    assert pipeline.chaos.run_chaos_monkey(60, 10) == 6
    assert len(pipeline.chaos.experiments_log) == 6


def test_report_generation(pipeline, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    c = pipeline.chaos
    c.network_latency(0.05, 20)
    c.service_failure("s3", 0.05)
    c.generate_report()
    assert (
        json.loads((tmp_path / "chaos_report.json").read_text())["total_experiments"]
        == 2
    )
