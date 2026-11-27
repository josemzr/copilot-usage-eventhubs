import argparse
import asyncio
import gzip
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

from consumer.cli import bounded_receive, capture, duration, private_file, private_output, utc_start, write_line
from consumer.records import Analyzer, DecodeError, body_summary, decode_records, redacted_transport


def record(kind="request", event_id="synthetic-event-1", request_id="synthetic-request-1"):
    return {
        "type": kind, "event_id": event_id, "github_request_id": request_id,
        "user_id": 1, "enterprise_id": 2, "endpoint": "synthetic-endpoint",
        "@timestamp": 0,
        "body": json.dumps({"messages": ["SYNTHETIC_PRIVATE_PROMPT"], "agent_name": "PRIVATE_AGENT"}),
    }


class TransportTests(unittest.TestCase):
    def test_supported_transports(self):
        items = [record(), record("response", "synthetic-event-2")]
        for data in (
            json.dumps(items[0]).encode(), json.dumps(items).encode(),
            ("\n".join(json.dumps(item) for item in items) + "\n").encode(),
            gzip.compress(json.dumps(items).encode()),
        ):
            with self.subTest(data=data[:20]):
                decoded = decode_records(data)
                self.assertEqual(decoded[0], items[0])
                self.assertTrue(all(isinstance(item, dict) for item in decoded))

    def test_malformed_transport_is_not_silently_skipped(self):
        for data in (b"", b"[]", b"42", b"[{} , 1]", b"{}\nbroken", b"\xff", b'{"x":NaN}',
                     b"\x1f\x8bnot-gzip"):
            with self.subTest(data=data):
                with self.assertRaises(DecodeError):
                    decode_records(data)

    def test_gzip_expansion_limit(self):
        with patch("consumer.records.MAX_DECODED_BYTES", 100):
            with self.assertRaisesRegex(DecodeError, "decoded_size_limit"):
                decode_records(gzip.compress(b" " * 101))

    def test_unsupported_header_shape_cannot_be_saved_as_raw(self):
        with self.assertRaisesRegex(DecodeError, "unsupported_headers_shape"):
            redacted_transport([{"headers": "Authorization: SYNTHETIC_SECRET"}])


class AnalysisTests(unittest.TestCase):
    def test_dedup_and_out_of_order_correlation(self):
        analyzer = Analyzer()
        response = record("response", "synthetic-event-2")
        analyzer.inspect(response)
        analyzer.inspect(response)
        analyzer.inspect(record())
        summary = analyzer.summary()
        self.assertEqual(summary["request_ids_with_both_types"], 1)
        self.assertEqual(summary["counts"]["duplicates"], 1)
        self.assertEqual(summary["counts"]["distinct_response_records"], 1)
        self.assertEqual(summary["counts"]["records_received"], 3)

    def test_conflicting_duplicate_and_missing_ids(self):
        analyzer = Analyzer()
        analyzer.inspect(record())
        altered = record()
        altered["body"] = "{}"
        self.assertEqual(analyzer.inspect(altered)["kind"], "duplicate_conflict")
        missing = record(event_id=None, request_id=None)
        analyzer.inspect(missing)
        analyzer.inspect(missing)
        self.assertEqual(analyzer.summary()["counts"]["records_without_event_id"], 2)
        self.assertEqual(analyzer.summary()["counts"]["usage_records_without_request_id"], 2)

    def test_body_statuses_and_schema_validation(self):
        self.assertEqual(body_summary({"body": "{"})["status"], "malformed")
        self.assertEqual(body_summary({"body": "{", "truncated": True})["status"], "truncated_malformed")
        self.assertEqual(body_summary({"body": "{}", "truncated": True})["status"], "truncated_parseable")
        self.assertEqual(body_summary({"body": {}})["status"], "non_string_or_missing")
        item = record()
        item["user_id"] = True
        self.assertIn("user_id", Analyzer().inspect(item)["schema_issues"])

    def test_observed_body_formats_and_timestamp_mismatch(self):
        sse = 'event: delta\ndata: {"text":"SYNTHETIC_PRIVATE_PROMPT"}\n\n'
        summary = body_summary({"body": sse})
        self.assertEqual(summary["status"], "sse_parsed")
        self.assertEqual(summary["json_frames"], 1)
        self.assertNotIn("SYNTHETIC_PRIVATE_PROMPT", json.dumps(summary))
        partial = body_summary({"body": sse + 'data: {"text":', "truncated": True})
        self.assertEqual(partial["status"], "truncated_sse_malformed")
        self.assertEqual(partial["malformed_frames"], 1)
        encoded = body_summary({
            "body": "synthetic-opaque-body",
            "headers": {"Content-Encoding": ["zstd"], "Authorization": ["SECRET_TOKEN"]},
        })
        self.assertEqual(encoded["status"], "encoded_unparsed")
        self.assertEqual(encoded["declared_content_encoding"], "zstd")
        self.assertNotIn("SECRET_TOKEN", json.dumps(encoded))
        item = record()
        item["@timestamp"] = "1700000000000"
        inspected = Analyzer().inspect(item)
        self.assertEqual(inspected["timestamp"]["representation"], "epoch_ms_string")
        self.assertIn("@timestamp", inspected["schema_issues"])
        self.assertFalse(inspected["timestamp_is_epoch_ms_integer"])

    def test_capacity_is_explicit_not_evicted(self):
        analyzer = Analyzer(limit=1)
        analyzer.inspect(record())
        with self.assertRaisesRegex(DecodeError, "dedup_capacity_exceeded"):
            analyzer.inspect(record(event_id="synthetic-event-2"))
        analyzer = Analyzer(limit=1)
        analyzer.inspect(record(event_id=None))
        with self.assertRaisesRegex(DecodeError, "correlation_capacity_exceeded"):
            analyzer.inspect(record(event_id=None, request_id="synthetic-request-2"))

    def test_default_summary_never_emits_payload_or_identifiers(self):
        analyzer = Analyzer()
        item = record()
        item["secret_dynamic_key"] = "SECRET_TOKEN"
        stream = io.StringIO()
        write_line(stream, analyzer.inspect(item))
        write_line(stream, analyzer.summary())
        output = stream.getvalue()
        for secret in ("SYNTHETIC_PRIVATE_PROMPT", "PRIVATE_AGENT", "SECRET_TOKEN",
                       "synthetic-endpoint", "synthetic-event-1", "synthetic-request-1",
                       "secret_dynamic_key"):
            self.assertNotIn(secret, output)
        self.assertIn('"agent_name": "str"', output)

    def test_audit_records_not_counted_as_usage(self):
        analyzer = Analyzer()
        self.assertEqual(analyzer.inspect({"action": "synthetic.action"})["kind"], "other")
        self.assertNotIn("distinct_request_records", analyzer.summary()["counts"])


class PrivacyTests(unittest.TestCase):
    def test_external_files_have_private_permissions_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as parent:
            directory = private_output(Path(parent) / "new-capture")
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
            with private_file(directory, "metadata.jsonl") as stream:
                write_line(stream, {"kind": "synthetic"})
            self.assertEqual((directory / "metadata.jsonl").stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                private_file(directory, "metadata.jsonl")
            with self.assertRaises(FileExistsError):
                private_output(directory)

    def test_repo_and_symlink_to_repo_rejected(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent) / "repo"
            root.mkdir()
            alias = Path(parent) / "alias"
            os.symlink(root, alias)
            with patch("consumer.cli.REPO_ROOT", root):
                for path in (root, root / "capture", alias / "capture"):
                    with self.assertRaises(ValueError):
                        private_output(path)


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_receiver_stops_at_deadline(self):
        cancelled = asyncio.Event()

        class Client:
            async def receive(self, **kwargs):
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

        await asyncio.wait_for(
            bounded_receive(Client(), None, None, "@latest", 0.02, asyncio.Event()), 0.5
        )
        self.assertTrue(cancelled.is_set())

    async def test_error_stop_and_receive_exception(self):
        stop = asyncio.Event()

        class Client:
            async def receive(self, **kwargs):
                stop.set()
                await asyncio.Event().wait()

        await asyncio.wait_for(bounded_receive(Client(), None, None, "-1", 5, stop), 0.5)

        class Broken:
            async def receive(self, **kwargs):
                raise RuntimeError("synthetic failure")

        with self.assertRaises(RuntimeError):
            await bounded_receive(Broken(), None, None, "-1", 5, asyncio.Event())

    async def test_capture_raw_is_opt_in_and_stdout_stays_private(self):
        item = record()
        item["headers"] = {
            "aUtHoRiZaTiOn": ["CANARY_AUTH_SECRET"],
            "Proxy-Authorization": "CANARY_PROXY_SECRET",
            "COOKIE": ["CANARY_COOKIE_SECRET"],
            "set-cookie": ["CANARY_SESSION_SECRET"],
            "X-Api-Key": ["CANARY_API_SECRET"],
            "Ocp-Apim-Subscription-Key": ["CANARY_SUBSCRIPTION_SECRET"],
            "Content-Encoding": ["identity"],
            "Copilot-Integration-Id": ["synthetic-client"],
        }
        payload = json.dumps(item).encode()

        class Context:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

        class Client(Context):
            async def get_partition_ids(self):
                return ["0"]

            async def get_partition_properties(self, partition):
                return {"is_empty": False, "beginning_sequence_number": 0,
                        "last_enqueued_sequence_number": 0}

            async def receive(self, **kwargs):
                await kwargs["on_event"](
                    SimpleNamespace(partition_id="0"),
                    SimpleNamespace(enqueued_time=None, sequence_number=1, offset=0, body=[payload]),
                )
                await asyncio.Event().wait()

        for raw in (False, True):
            with tempfile.TemporaryDirectory() as parent:
                directory = private_output(Path(parent) / "capture")
                args = SimpleNamespace(namespace="synthetic.example", hub="synthetic",
                                       consumer_group="synthetic", start="-1", seconds=0.02, raw=raw)
                stdout = io.StringIO()
                with patch("azure.eventhub.aio.EventHubConsumerClient", Client), \
                     patch("azure.identity.aio.AzureCliCredential", Context), redirect_stdout(stdout):
                    self.assertEqual(await capture(args, directory), 0)
                self.assertNotIn("SYNTHETIC_PRIVATE_PROMPT", stdout.getvalue())
                self.assertNotIn("SYNTHETIC_PRIVATE_PROMPT",
                                 (directory / "metadata.jsonl").read_text())
                self.assertEqual((directory / "raw.jsonl").exists(), raw)
                if raw:
                    import base64
                    transport = json.loads((directory / "raw.jsonl").read_text())
                    saved = base64.b64decode(transport["transport_base64"])
                    self.assertNotIn(b"CANARY_", saved)
                    restored = decode_records(saved)[0]
                    self.assertEqual(restored["body"], item["body"])
                    self.assertEqual(set(restored["headers"]), set(item["headers"]))
                    self.assertEqual(restored["headers"]["aUtHoRiZaTiOn"], ["[REDACTED]"])
                    self.assertEqual(restored["headers"]["Proxy-Authorization"], "[REDACTED]")
                    self.assertEqual(restored["headers"]["Copilot-Integration-Id"], ["synthetic-client"])
                    self.assertEqual({k: v for k, v in restored.items() if k != "headers"},
                                     {k: v for k, v in item.items() if k != "headers"})
                summary = json.loads((directory / "summary.json").read_text())
                self.assertEqual(summary["transport_messages"], 1)
                self.assertTrue(summary["connection_preflight_passed"])
                self.assertFalse(summary["github_flow_verified"])

    async def test_preflight_failure_is_not_a_successful_empty_capture(self):
        class Broken:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get_partition_ids(self):
                raise RuntimeError("SECRET_EXCEPTION_TEXT")

        with tempfile.TemporaryDirectory() as parent:
            directory = private_output(Path(parent) / "capture")
            args = SimpleNamespace(namespace="synthetic.example", hub="synthetic",
                                   consumer_group="synthetic", start="-1", seconds=0.02, raw=False)
            stdout = io.StringIO()
            with patch("azure.eventhub.aio.EventHubConsumerClient", Broken), \
                 patch("azure.identity.aio.AzureCliCredential", Broken), redirect_stdout(stdout):
                self.assertEqual(await capture(args, directory), 1)
            self.assertNotIn("SECRET_EXCEPTION_TEXT", stdout.getvalue())
            summary = json.loads((directory / "summary.json").read_text())
            self.assertFalse(summary["connection_preflight_passed"])
            self.assertEqual(summary["failures"], ["receive_RuntimeError"])

    async def test_nonempty_earliest_backlog_is_not_reported_as_success(self):
        class Empty:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get_partition_ids(self):
                return ["0"]

            async def get_partition_properties(self, partition):
                return {"is_empty": False, "beginning_sequence_number": 0,
                        "last_enqueued_sequence_number": 0}

            async def receive(self, **kwargs):
                await asyncio.Event().wait()

        with tempfile.TemporaryDirectory() as parent:
            directory = private_output(Path(parent) / "capture")
            args = SimpleNamespace(namespace="synthetic.example", hub="synthetic",
                                   consumer_group="synthetic", start="-1", seconds=0.02, raw=False)
            with patch("azure.eventhub.aio.EventHubConsumerClient", Empty), \
                 patch("azure.identity.aio.AzureCliCredential", Empty), redirect_stdout(io.StringIO()):
                self.assertEqual(await capture(args, directory), 1)
            summary = json.loads((directory / "summary.json").read_text())
            self.assertTrue(summary["connection_preflight_passed"])
            self.assertIn("retained_backlog_not_observed", summary["failures"])


class ArgumentTests(unittest.TestCase):
    def test_explicit_start_and_finite_runtime(self):
        self.assertEqual(utc_start("earliest"), "-1")
        self.assertEqual(utc_start("latest"), "@latest")
        self.assertEqual(utc_start("2026-01-01T00:00:00Z").utcoffset().total_seconds(), 0)
        for value in ("2026-01-01", "2026-01-01T00:00:00+01:00"):
            with self.assertRaises(argparse.ArgumentTypeError):
                utc_start(value)
        for value in ("nan", "inf", "0", "-1", "3601"):
            with self.assertRaises(argparse.ArgumentTypeError):
                duration(value)


if __name__ == "__main__":
    unittest.main()
