from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parent
TEST_ROOT = ROOT / "tests" / "integration"
MATRIX_PATH = TEST_ROOT / "component_matrix.json"
REPORT_PATH = ROOT / "results" / "relatorio_integracao.csv"
BROKER_ENV_VARS = (
    ("nuvem", "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS"),
    ("jetson", "ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS"),
)


class IntegrationResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records: list[dict[str, str]] = []

    @staticmethod
    def _component(test: unittest.case.TestCase) -> str:
        test_id = test.id()
        marker = "tests.integration."
        if marker in test_id:
            return test_id.split(marker, 1)[1].split(".", 1)[0].upper()
        return test_id.split(".", 1)[0].upper()

    def _record(self, test, result: str, detail: str = "") -> None:
        self.records.append(
            {
                "component": self._component(test),
                "test": test.id().rsplit(".", 1)[-1],
                "result": result,
                "detail": detail.strip().replace("\r", " ").replace("\n", " ")[:1200],
            }
        )

    def addSuccess(self, test):
        super().addSuccess(test)
        self._record(test, "APROVADO")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._record(test, "REPROVADO", self._failure_summary(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self._record(test, "ERRO", self._failure_summary(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self._record(test, "BLOQUEADO", reason)

    def _failure_summary(self, error, test) -> str:
        exception = error[1]
        return f"{type(exception).__name__}: {exception}"


def _write_report(records: list[dict[str, str]]) -> None:
    with MATRIX_PATH.open(encoding="utf-8") as source:
        matrix = json.load(source)
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    by_broker_component: dict[str, dict[str, list[dict[str, str]]]] = {
        broker_name: {} for broker_name, _ in BROKER_ENV_VARS
    }
    for record in records:
        by_broker_component[record["broker"]].setdefault(
            record["component"], []
        ).append(record)

    with REPORT_PATH.open("w", encoding="utf-8-sig", newline="") as destination:
        writer = csv.writer(destination, delimiter=";")
        writer.writerow(
            [
                "Barramento",
                "Componente",
                "Teste / fluxo avaliado",
                "Resultado",
                "Interface avaliada",
                "Observações",
            ]
        )
        for broker_name, _ in BROKER_ENV_VARS:
            for item in matrix:
                outcomes = by_broker_component[broker_name].get(
                    item["component"], []
                )
                if not outcomes:
                    writer.writerow(
                        [
                            broker_name,
                            item["component"],
                            item["test"] or "—",
                            item["status_without_test"],
                            item["interface"],
                            item["observation"],
                        ]
                    )
                    continue
                for outcome in outcomes:
                    detail = outcome["detail"] or item["observation"]
                    writer.writerow(
                        [
                            broker_name,
                            item["component"],
                            outcome["test"],
                            outcome["result"],
                            item["interface"],
                            detail,
                        ]
                    )


def _configured_brokers(
    environ: dict[str, str] | None = None,
) -> tuple[tuple[str, str], ...]:
    environment = os.environ if environ is None else environ
    brokers = []
    missing = []
    for broker_name, env_name in BROKER_ENV_VARS:
        bootstrap_servers = environment.get(env_name, "").strip()
        if not bootstrap_servers:
            missing.append(env_name)
        else:
            brokers.append((broker_name, bootstrap_servers))
    if missing:
        raise RuntimeError(
            "Configure os endpoints Kafka de teste/staging antes de executar: "
            + ", ".join(missing)
        )
    return tuple(brokers)


def _upload_report_to_gcs(
    report_path: Path,
    bucket_name: str,
    prefix: str = "b4",
    storage_client=None,
) -> tuple[str, str]:
    if storage_client is None:
        try:
            from google.cloud import storage
        except ImportError as error:
            raise RuntimeError(
                "Para enviar o relatório ao Cloud Storage, instale "
                "`google-cloud-storage`."
            ) from error
        storage_client = storage.Client()

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    normalized_prefix = prefix.strip("/") or "b4"
    run_blob_name = f"{normalized_prefix}/relatorio_integracao_{timestamp}.csv"
    latest_blob_name = f"{normalized_prefix}/latest.csv"
    bucket = storage_client.bucket(bucket_name)
    bucket.blob(run_blob_name).upload_from_filename(
        str(report_path), content_type="text/csv"
    )
    bucket.blob(latest_blob_name).upload_from_filename(
        str(report_path), content_type="text/csv"
    )
    return run_blob_name, latest_blob_name


def _load_component_suite(kafka_components: tuple[str, ...]) -> unittest.TestSuite:
    suite = unittest.TestSuite()
    for component in kafka_components:
        suite.addTests(
            unittest.defaultTestLoader.discover(
                str(TEST_ROOT / component),
                pattern="test_*.py",
                top_level_dir=str(ROOT),
            )
        )
    return suite


def _run_broker_suites(runner, suite_loader, kafka_components, brokers):
    records = []
    failed = False
    for broker_name, bootstrap_servers in brokers:
        print(
            f"\n=== Barramento {broker_name}: {bootstrap_servers} ===",
            flush=True,
        )
        with patch.dict(
            os.environ,
            {"ODS_KAFKA_BOOTSTRAP_SERVERS": bootstrap_servers},
        ):
            result = runner.run(suite_loader(kafka_components))
        records.extend(
            {**record, "broker": broker_name} for record in result.records
        )
        failed = failed or bool(result.failures or result.errors)
    return records, failed


def _run_local_tests(runner):
    suite = unittest.TestSuite()
    suite.addTests(
        unittest.defaultTestLoader.loadTestsFromName(
            "tests.integration.test_kafka_client"
        )
    )
    suite.addTests(
        unittest.defaultTestLoader.loadTestsFromName(
            "tests.integration.test_run_integration"
        )
    )
    result = runner.run(suite)
    return result.records, bool(result.failures or result.errors)


def main() -> int:
    brokers = _configured_brokers()
    kafka_components = (
        "b2",
        "i2",
        "i3",
        "i9",
        "p6",
        "p7",
        "s1",
        "s2",
        "s3",
        "s4",
        "s5",
        "s6",
    )
    runner = unittest.TextTestRunner(verbosity=2, resultclass=IntegrationResult)
    records, failed = _run_broker_suites(
        runner,
        _load_component_suite,
        kafka_components,
        brokers,
    )
    print("\n=== Testes locais do executor ===", flush=True)
    _, local_tests_failed = _run_local_tests(runner)
    _write_report(records)
    print(f"\nPlanilha atualizada: {REPORT_PATH}")
    bucket_name = os.environ.get("ODS_REPORT_GCS_BUCKET", "").strip()
    if bucket_name:
        uploaded = _upload_report_to_gcs(
            REPORT_PATH,
            bucket_name,
            os.environ.get("ODS_REPORT_GCS_PREFIX", "b4"),
        )
        print(
            "Relatório enviado ao Cloud Storage: "
            f"gs://{bucket_name}/{uploaded[0]} e gs://{bucket_name}/{uploaded[1]}"
        )
    return 1 if failed or local_tests_failed else 0


if __name__ == "__main__":
    sys.exit(main())
