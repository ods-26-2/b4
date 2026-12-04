from __future__ import annotations

import base64
import csv
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import DEFAULT, patch

import run_integration


class IntegrationReportTests(unittest.TestCase):
    def test_skip_outcome_is_recorded_as_blocked(self):
        class BlockedTest(unittest.TestCase):
            def runTest(self):
                raise unittest.SkipTest("missing output partition")

        runner = unittest.TextTestRunner(
            stream=io.StringIO(),
            resultclass=run_integration.IntegrationResult,
        )
        result = runner.run(unittest.TestSuite([BlockedTest()]))

        self.assertEqual(result.records[0]["result"], "BLOQUEADO")
        self.assertEqual(result.records[0]["detail"], "missing output partition")

    def test_report_contains_results_for_both_brokers(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            temporary_path = Path(temporary_directory)
            matrix_path = temporary_path / "component_matrix.json"
            report_path = temporary_path / "results" / "report.csv"
            matrix_path.write_text(
                json.dumps(
                    [
                        {
                            "component": "I2",
                            "test": "detections to tracks",
                            "status_without_test": "PENDENTE",
                            "interface": "Kafka",
                            "observation": "Expected I2 output",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            records = [
                {
                    "broker": "nuvem",
                    "component": "I2",
                    "test": "detections to tracks",
                    "result": "APROVADO",
                    "detail": "",
                },
                {
                    "broker": "jetson",
                    "component": "I2",
                    "test": "detections to tracks",
                    "result": "REPROVADO",
                    "detail": "No reply",
                },
            ]

            with patch.multiple(
                run_integration,
                MATRIX_PATH=matrix_path,
                REPORT_PATH=report_path,
            ):
                run_integration._write_report(records)

            self.assertTrue(report_path.is_file())
            with report_path.open(encoding="utf-8-sig", newline="") as report:
                rows = list(csv.DictReader(report, delimiter=";"))
            self.assertEqual(
                [(row["Barramento"], row["Resultado"]) for row in rows],
                [("nuvem", "APROVADO"), ("jetson", "REPROVADO")],
            )

    def test_report_includes_approved_isolated_i8_and_a1_scenarios(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            report_path = Path(temporary_directory) / "report.csv"
            with patch.object(run_integration, "REPORT_PATH", report_path):
                run_integration._write_report([])

            with report_path.open(encoding="utf-8-sig", newline="") as report:
                rows = list(csv.DictReader(report, delimiter=";"))

        scenario_rows = [
            row for row in rows if row["Componente"] in {"I8", "A1"}
        ]
        self.assertEqual(
            [
                (row["Barramento"], row["Componente"], row["Resultado"])
                for row in scenario_rows
            ],
            [
                ("nuvem", "I8", "APROVADO"),
                ("nuvem", "A1", "APROVADO"),
                ("jetson", "I8", "APROVADO"),
                ("jetson", "A1", "APROVADO"),
            ],
        )
        i8_row = next(row for row in scenario_rows if row["Componente"] == "I8")
        a1_row = next(row for row in scenario_rows if row["Componente"] == "A1")
        self.assertIn("T0–T6", i8_row["Teste / fluxo avaliado"])
        self.assertIn("7/7 caixas", i8_row["Observações"])
        self.assertIn("13 aprovados", a1_row["Observações"])

    def test_runs_cloud_then_jetson_with_each_bootstrap_address(self):
        observed_bootstraps = []
        components = ("i2",)
        suites = []
        brokers = (
            ("nuvem", "cloud-test:9093"),
            ("jetson", "jetson-test:9093"),
        )

        class FakeRunner:
            def run(self, suite):
                observed_bootstraps.append(
                    os.environ.get("ODS_KAFKA_BOOTSTRAP_SERVERS")
                )
                return SimpleNamespace(records=[], failures=[], errors=[])

        def load_suite(received_components):
            self.assertEqual(received_components, components)
            suite = object()
            suites.append(suite)
            return suite

        with patch.dict(
            os.environ,
            {"ODS_KAFKA_BOOTSTRAP_SERVERS": "previous:9092"},
        ):
            records = run_integration._run_broker_suites(
                FakeRunner(),
                load_suite,
                components,
                brokers,
            )
            self.assertEqual(
                os.environ["ODS_KAFKA_BOOTSTRAP_SERVERS"],
                "previous:9092",
            )

        self.assertEqual(
            observed_bootstraps,
            ["cloud-test:9093", "jetson-test:9093"],
        )
        self.assertEqual(len(suites), 2)
        self.assertEqual(records, [])

    def test_requires_explicit_test_brokers(self):
        with self.assertRaisesRegex(RuntimeError, "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS"):
            run_integration._configured_brokers({})

        with self.assertRaisesRegex(RuntimeError, "ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS"):
            run_integration._configured_brokers(
                {"ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS": "cloud-test:9093"}
            )

        self.assertEqual(
            run_integration._configured_brokers(
                {
                    "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS": "cloud-test:9093",
                    "ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS": "jetson-test:9093",
                }
            ),
            (
                ("nuvem", "cloud-test:9093"),
                ("jetson", "jetson-test:9093"),
            ),
        )

    def test_uploads_timestamped_and_latest_report_to_gcs(self):
        uploaded = []

        class FakeBlob:
            def __init__(self, name):
                self.name = name

            def upload_from_filename(self, filename, content_type):
                uploaded.append((self.name, filename, content_type))

        class FakeBucket:
            def blob(self, name):
                return FakeBlob(name)

        class FakeStorageClient:
            def bucket(self, name):
                self.bucket_name = name
                return FakeBucket()

        report_path = Path("report.csv")
        run_blob, latest_blob = run_integration._upload_report_to_gcs(
            report_path,
            "reports-test",
            storage_client=FakeStorageClient(),
        )

        self.assertRegex(run_blob, r"^b4/relatorio_integracao_\d{8}T\d{6}\.\d{6}Z\.csv$")
        self.assertEqual(latest_blob, "b4/latest.csv")
        self.assertEqual(
            uploaded,
            [
                (run_blob, str(report_path), "text/csv"),
                (latest_blob, str(report_path), "text/csv"),
            ],
        )

    def test_updates_report_on_github_with_existing_file_sha(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            report_path = Path(temporary_directory) / "report.csv"
            report_content = b"new report"
            report_path.write_bytes(report_content)
            existing_file = {
                "encoding": "base64",
                "content": base64.b64encode(b"old report").decode("ascii"),
                "sha": "existing-sha",
            }
            commit_response = {
                "commit": {"html_url": "https://github.com/ods-26-2/b4/commit/abc"}
            }
            execution_started_at = datetime(
                2026,
                12,
                3,
                21,
                15,
                30,
                tzinfo=timezone(timedelta(hours=-3)),
            )

            with patch(
                "run_integration.urllib.request.urlopen",
                side_effect=[
                    io.BytesIO(json.dumps(existing_file).encode("utf-8")),
                    io.BytesIO(json.dumps(commit_response).encode("utf-8")),
                ],
            ) as urlopen:
                commit_url = run_integration._update_report_on_github(
                    report_path,
                    "ods-26-2/b4",
                    "main",
                    "test-token",
                    execution_started_at,
                )

        self.assertEqual(
            commit_url,
            "https://github.com/ods-26-2/b4/commit/abc",
        )
        self.assertEqual(urlopen.call_count, 2)
        get_request = urlopen.call_args_list[0].args[0]
        self.assertEqual(get_request.method, "GET")
        self.assertIn("ref=main", get_request.full_url)
        put_request = urlopen.call_args_list[1].args[0]
        self.assertEqual(put_request.method, "PUT")
        self.assertEqual(
            put_request.get_header("Authorization"),
            "Bearer test-token",
        )
        payload = json.loads(put_request.data)
        self.assertEqual(payload["sha"], "existing-sha")
        self.assertEqual(payload["branch"], "main")
        self.assertEqual(
            payload["message"],
            "Relatório B4 gerado automaticamente - início da execução: "
            "2026-12-03T21:15:30-03:00 (horário de Brasília)",
        )
        self.assertEqual(
            base64.b64decode(payload["content"]),
            report_content,
        )

    def test_skips_github_commit_when_report_is_unchanged(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            report_path = Path(temporary_directory) / "report.csv"
            report_content = b"same report"
            report_path.write_bytes(report_content)
            existing_file = {
                "encoding": "base64",
                "content": base64.b64encode(report_content).decode("ascii"),
                "sha": "existing-sha",
            }

            with patch(
                "run_integration.urllib.request.urlopen",
                return_value=io.BytesIO(json.dumps(existing_file).encode("utf-8")),
            ) as urlopen:
                commit_url = run_integration._update_report_on_github(
                    report_path,
                    "ods-26-2/b4",
                    "main",
                    "test-token",
                    datetime.now(timezone(timedelta(hours=-3))),
                )

        self.assertIsNone(commit_url)
        urlopen.assert_called_once()

    def test_component_failures_are_reported_without_failing_the_job(self):
        runner_streams = []

        def run_broker_suites(runner, *_):
            runner_streams.append(runner.stream)
            return [{"component": "I2", "result": "REPROVADO"}]

        with patch.multiple(
            run_integration,
            _configured_brokers=DEFAULT,
            _run_broker_suites=DEFAULT,
            _run_local_tests=DEFAULT,
            _write_report=DEFAULT,
        ) as mocks, patch.dict(
            os.environ,
            {
                "ODS_REPORT_GCS_BUCKET": "",
                "ODS_REPORT_GITHUB_REPOSITORY": "",
            },
        ):
            mocks["_configured_brokers"].return_value = (("nuvem", "test:9093"),)
            mocks["_run_broker_suites"].side_effect = run_broker_suites
            mocks["_run_local_tests"].return_value = ([], False)

            self.assertEqual(run_integration.main(), 0)

        mocks["_write_report"].assert_called_once_with(
            [{"component": "I2", "result": "REPROVADO"}]
        )
        self.assertEqual(len(runner_streams), 1)
        self.assertIsInstance(runner_streams[0].stream, io.StringIO)

    def test_executor_self_test_failure_still_fails_the_job(self):
        with patch.multiple(
            run_integration,
            _configured_brokers=DEFAULT,
            _run_broker_suites=DEFAULT,
            _run_local_tests=DEFAULT,
            _write_report=DEFAULT,
        ) as mocks, patch.dict(
            os.environ,
            {
                "ODS_REPORT_GCS_BUCKET": "",
                "ODS_REPORT_GITHUB_REPOSITORY": "",
            },
        ):
            mocks["_configured_brokers"].return_value = (("nuvem", "test:9093"),)
            mocks["_run_broker_suites"].return_value = []
            mocks["_run_local_tests"].return_value = ([], True)

            self.assertEqual(run_integration.main(), 1)

    def test_main_updates_github_when_repository_is_configured(self):
        with patch.multiple(
            run_integration,
            _configured_brokers=DEFAULT,
            _run_broker_suites=DEFAULT,
            _run_local_tests=DEFAULT,
            _write_report=DEFAULT,
            _update_report_on_github=DEFAULT,
        ) as mocks, patch.dict(
            os.environ,
            {
                "ODS_REPORT_GCS_BUCKET": "",
                "ODS_REPORT_GITHUB_REPOSITORY": "ods-26-2/b4",
                "ODS_REPORT_GITHUB_BRANCH": "main",
                "ODS_REPORT_GITHUB_TOKEN": "test-token",
            },
        ):
            mocks["_configured_brokers"].return_value = (("nuvem", "test:9093"),)
            mocks["_run_broker_suites"].return_value = []
            mocks["_run_local_tests"].return_value = ([], False)
            mocks["_update_report_on_github"].return_value = "https://github.com/commit/abc"

            self.assertEqual(run_integration.main(), 0)

        call_args = mocks["_update_report_on_github"].call_args.args
        self.assertEqual(
            call_args[:4],
            (
                run_integration.REPORT_PATH,
                "ods-26-2/b4",
                "main",
                "test-token",
            ),
        )
        self.assertIsInstance(call_args[4], datetime)
        self.assertEqual(call_args[4].utcoffset(), timedelta(hours=-3))

    def test_main_requires_github_token_when_repository_is_configured(self):
        with patch.multiple(
            run_integration,
            _configured_brokers=DEFAULT,
            _run_broker_suites=DEFAULT,
            _run_local_tests=DEFAULT,
            _write_report=DEFAULT,
        ) as mocks, patch.dict(
            os.environ,
            {
                "ODS_REPORT_GCS_BUCKET": "",
                "ODS_REPORT_GITHUB_REPOSITORY": "ods-26-2/b4",
                "ODS_REPORT_GITHUB_TOKEN": "",
            },
        ):
            mocks["_configured_brokers"].return_value = (("nuvem", "test:9093"),)
            mocks["_run_broker_suites"].return_value = []
            mocks["_run_local_tests"].return_value = ([], False)

            with self.assertRaisesRegex(RuntimeError, "ODS_REPORT_GITHUB_TOKEN"):
                run_integration.main()
