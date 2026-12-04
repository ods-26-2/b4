from __future__ import annotations

import base64
import csv
import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import urllib.error
import urllib.parse
import urllib.request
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
BRASILIA_TIMEZONE = timezone(timedelta(hours=-3))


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


def _update_report_on_github(
    report_path: Path,
    repository: str,
    branch: str,
    token: str,
    execution_started_at: datetime,
) -> str | None:
    repository_parts = repository.strip("/").split("/")
    if len(repository_parts) != 2 or not all(repository_parts):
        raise ValueError("ODS_REPORT_GITHUB_REPOSITORY deve ser owner/repo.")
    if not branch.strip():
        raise ValueError("ODS_REPORT_GITHUB_BRANCH não pode ficar vazio.")

    report_content = report_path.read_bytes()
    file_path = "results/relatorio_integracao.csv"
    api_url = (
        "https://api.github.com/repos/"
        f"{repository_parts[0]}/{repository_parts[1]}/contents/{file_path}"
    )
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "User-Agent": "b4-integration",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    get_request = urllib.request.Request(
        f"{api_url}?{urllib.parse.urlencode({'ref': branch})}",
        headers=headers,
        method="GET",
    )
    try:
        with urllib.request.urlopen(get_request, timeout=30) as response:
            remote_file = json.load(response)
    except urllib.error.HTTPError as error:
        raise RuntimeError(
            f"GitHub respondeu HTTP {error.code} ao ler {file_path} "
            f"em {repository}:{branch}."
        ) from error

    if remote_file.get("encoding") != "base64":
        raise RuntimeError("GitHub não retornou o CSV em formato base64.")
    remote_content = base64.b64decode(remote_file["content"])
    if remote_content == report_content:
        return None

    execution_timestamp = execution_started_at.astimezone(
        BRASILIA_TIMEZONE
    ).isoformat(timespec="seconds")
    payload = {
        "message": (
            "Relatório B4 gerado automaticamente - "
            f"início da execução: {execution_timestamp} (horário de Brasília)"
        ),
        "content": base64.b64encode(report_content).decode("ascii"),
        "sha": remote_file["sha"],
        "branch": branch,
    }
    put_request = urllib.request.Request(
        api_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={**headers, "Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urllib.request.urlopen(put_request, timeout=30) as response:
            commit = json.load(response)
    except urllib.error.HTTPError as error:
        raise RuntimeError(
            f"GitHub respondeu HTTP {error.code} ao atualizar {file_path} "
            f"em {repository}:{branch}."
        ) from error
    return commit["commit"]["html_url"]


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


def _run_broker_suites(
    runner, suite_loader, kafka_components, brokers
) -> list[dict[str, str]]:
    records = []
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
    return records


def _run_local_tests(runner):
    suite = unittest.TestSuite()
    suite.addTests(
        unittest.defaultTestLoader.loadTestsFromName(
            "tests.integration.test_kafka_client"
        )
    )
    suite.addTests(
        unittest.defaultTestLoader.loadTestsFromName(
            "tests.integration.test_contract_validation"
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
    execution_started_at = datetime.now(BRASILIA_TIMEZONE)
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
    runner = unittest.TextTestRunner(
        stream=io.StringIO(),
        verbosity=2,
        resultclass=IntegrationResult,
    )
    records = _run_broker_suites(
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
    repository = os.environ.get("ODS_REPORT_GITHUB_REPOSITORY", "").strip()
    if repository:
        token = os.environ.get("ODS_REPORT_GITHUB_TOKEN", "").strip()
        if not token:
            raise RuntimeError(
                "ODS_REPORT_GITHUB_TOKEN é obrigatório quando "
                "ODS_REPORT_GITHUB_REPOSITORY está configurado."
            )
        branch = os.environ.get("ODS_REPORT_GITHUB_BRANCH", "main").strip()
        commit_url = _update_report_on_github(
            REPORT_PATH,
            repository,
            branch,
            token,
            execution_started_at,
        )
        if commit_url:
            print(f"Relatório atualizado no GitHub: {commit_url}")
        else:
            print("Relatório do GitHub já estava atualizado.")
    # Component outcomes belong in the report; the exit code reflects executor health.
    return 1 if local_tests_failed else 0


if __name__ == "__main__":
    sys.exit(main())
