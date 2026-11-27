"""Receive with Azure CLI credentials; only explicit --raw writes payloads."""

import argparse
import asyncio
import base64
import json
import logging
import math
import os
import sys
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from .records import Analyzer, DecodeError, decode_records, redacted_transport

REPO_ROOT = Path(__file__).resolve().parents[1]


def utc_start(value):
    if value in ("earliest", "latest"):
        return "-1" if value == "earliest" else "@latest"
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use earliest, latest, or an ISO UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise argparse.ArgumentTypeError("Start timestamp must explicitly use UTC")
    return parsed


def duration(value):
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Duration must be a finite positive number") from exc
    if not math.isfinite(seconds) or not 0 < seconds <= 3600:
        raise argparse.ArgumentTypeError("Duration must be greater than zero and at most 3600 seconds")
    return seconds


def private_output(path):
    resolved = Path(path).expanduser().resolve()
    repo = REPO_ROOT.resolve()
    if resolved == repo or repo in resolved.parents:
        raise ValueError("Output must be outside the repository")
    # A new directory prevents existing files/symlinks from redirecting writes.
    resolved.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(resolved, 0o700)
    return resolved


def private_file(directory, name):
    fd = os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    os.fchmod(fd, 0o600)
    return os.fdopen(fd, "w", encoding="utf-8")


def write_line(stream, value):
    stream.write(json.dumps(value, allow_nan=False) + "\n")
    stream.flush()


async def bounded_receive(client, on_event, on_error, start, seconds, stop):
    receive = asyncio.create_task(client.receive(
        on_event=on_event, on_error=on_error, starting_position=start,
        starting_position_inclusive=True, max_wait_time=1,
    ))
    stopped = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait(
            (receive, stopped), timeout=seconds, return_when=asyncio.FIRST_COMPLETED
        )
        if receive in done:
            await receive
    finally:
        receive.cancel()
        stopped.cancel()
        await asyncio.gather(receive, stopped, return_exceptions=True)


async def capture(args, output):
    from azure.eventhub.aio import EventHubConsumerClient
    from azure.identity.aio import AzureCliCredential

    analyzer = Analyzer()
    failures = []
    transport_count = 0
    preflight_passed = False
    partition_snapshot = []
    started = time.monotonic()
    stop = asyncio.Event()
    with ExitStack() as files:
        metadata = files.enter_context(private_file(output, "metadata.jsonl"))
        raw = files.enter_context(private_file(output, "raw.jsonl")) if args.raw else None

        async def on_error(partition, error):
            failures.append("sdk_" + type(error).__name__)
            stop.set()

        async def on_event(partition, event):
            nonlocal transport_count
            if event is None or stop.is_set():
                return
            transport_count += 1
            enqueued = event.enqueued_time
            message = {
                "partition_id": partition.partition_id,
                "sequence_number": event.sequence_number,
                "offset": str(event.offset),
                "enqueued_utc": enqueued.isoformat() if enqueued else None,
                "received_utc": datetime.now(timezone.utc).isoformat(),
                "enqueue_age_seconds": (
                    (datetime.now(timezone.utc) - enqueued).total_seconds() if enqueued else None
                ),
            }
            try:
                data = b"".join(event.body)
                records = decode_records(data)
                if raw:
                    safe_data = redacted_transport(records)
                    write_line(raw, {
                        **message,
                        "transport_base64": base64.b64encode(safe_data).decode(),
                        "transport_representation": "decoded_json_array_with_redacted_headers",
                        "original_transport_encoding": (
                            "gzip" if data.startswith(b"\x1f\x8b") else "utf8_json_or_ndjson"
                        ),
                    })
                message["records"] = [analyzer.inspect(record) for record in records]
            except DecodeError as exc:
                message["failure"] = str(exc)
                failures.append(str(exc))
                stop.set()
            write_line(metadata, message)

        try:
            async with AzureCliCredential(process_timeout=15) as credential:
                async with EventHubConsumerClient(
                    fully_qualified_namespace=args.namespace, eventhub_name=args.hub,
                    consumer_group=args.consumer_group, credential=credential,
                    retry_total=1, auth_timeout=15,
                ) as client:
                    async def preflight():
                        ids = await client.get_partition_ids()
                        properties = await asyncio.gather(
                            *(client.get_partition_properties(partition) for partition in ids)
                        )
                        return [{
                            "partition_id": partition,
                            "is_empty": props["is_empty"],
                            "beginning_sequence_number": props["beginning_sequence_number"],
                            "last_enqueued_sequence_number": props["last_enqueued_sequence_number"],
                        } for partition, props in zip(ids, properties)]

                    partition_snapshot = await asyncio.wait_for(
                        preflight(), timeout=min(args.seconds, 15)
                    )
                    preflight_passed = True
                    remaining = args.seconds - (time.monotonic() - started)
                    if remaining > 0:
                        await bounded_receive(client, on_event, on_error, args.start, remaining, stop)
                    else:
                        failures.append("startup_exhausted_capture_deadline")
        except asyncio.CancelledError:
            failures.append("interrupted")
            raise
        except Exception as exc:
            # SDK exception messages can contain credentials: report class, never text.
            failures.append("receive_" + type(exc).__name__)
        finally:
            if (args.start == "-1" and transport_count == 0
                    and any(not p["is_empty"] for p in partition_snapshot)):
                failures.append("retained_backlog_not_observed")
            report = {
                **analyzer.summary(), "transport_messages": transport_count,
                "elapsed_seconds": round(time.monotonic() - started, 3),
                "failures": failures, "raw_capture_enabled": args.raw,
                "connection_preflight_passed": preflight_passed,
                "partition_snapshot": partition_snapshot,
                "github_flow_verified": False,
            }
            with private_file(output, "summary.json") as stream:
                write_line(stream, report)
            print(json.dumps(report))
    return 1 if failures else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", required=True, help="Fully qualified namespace hostname")
    parser.add_argument("--hub", default="copilot-usage")
    parser.add_argument("--consumer-group", default="payload-inspector")
    parser.add_argument("--start", required=True, type=utc_start)
    parser.add_argument("--seconds", default=60, type=duration)
    parser.add_argument("--output", required=True, help="New private directory outside the repository")
    parser.add_argument("--raw", action="store_true",
                        help="Capture sensitive bodies with authentication/session headers redacted")
    args = parser.parse_args(argv)
    # Disable SDK logging in this standalone CLI; all failures go to the explicit report.
    logging.disable(logging.CRITICAL)
    try:
        import azure.eventhub.aio
        import azure.identity.aio
    except ImportError:
        print("Missing Azure SDK dependencies; install requirements.txt.", file=sys.stderr)
        return 2
    try:
        output = private_output(args.output)
        return asyncio.run(capture(args, output))
    except KeyboardInterrupt:
        print("Capture interrupted; inspect the private summary for partial results.", file=sys.stderr)
        return 130
    except (ValueError, OSError) as exc:
        print(f"Private output failure ({type(exc).__name__}); "
              "use a new external directory with an existing parent.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
