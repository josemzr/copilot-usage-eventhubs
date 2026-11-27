"""Transport decoding and metadata-only analysis; no payload values are emitted."""

import gzip
import hashlib
import io
import json
import zlib
from collections import Counter
from datetime import datetime, timezone

MAX_DECODED_BYTES = 8 * 1024 * 1024
BODY_FIELDS = ("model", "messages", "tools", "agent", "agent_name", "mode_name")
SENSITIVE_HEADERS = frozenset((
    "authorization", "proxy-authorization", "cookie", "set-cookie",
    "api-key", "apikey", "x-api-key", "x-goog-api-key", "x-azure-api-key",
    "x-openai-api-key", "ocp-apim-subscription-key", "x-subscription-key",
    "x-auth-token", "x-access-token", "x-session-token", "x-session-id",
    "session-id", "x-csrf-token", "x-xsrf-token", "x-github-token",
    "x-ms-token-aad-access-token", "x-ms-token-aad-id-token",
))


class DecodeError(ValueError):
    pass


def strict_json(text):
    def reject_constant(value):
        raise ValueError("non_json_number")
    return json.loads(text, parse_constant=reject_constant)


def decode_records(data):
    if len(data) > MAX_DECODED_BYTES:
        raise DecodeError("transport_size_limit")
    if data.startswith(b"\x1f\x8b"):
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
                data = stream.read(MAX_DECODED_BYTES + 1)
        except (OSError, EOFError, zlib.error) as exc:
            raise DecodeError("invalid_gzip") from exc
    if len(data) > MAX_DECODED_BYTES:
        raise DecodeError("decoded_size_limit")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DecodeError("invalid_utf8") from exc
    try:
        parsed = strict_json(text)
        records = parsed if isinstance(parsed, list) else [parsed]
    except (ValueError, RecursionError):
        try:
            records = [strict_json(line) for line in text.splitlines() if line.strip()]
        except (ValueError, RecursionError) as exc:
            raise DecodeError("invalid_json_or_ndjson") from exc
    if not records or any(not isinstance(record, dict) for record in records):
        raise DecodeError("expected_object_records")
    return records


def redacted_transport(records):
    redacted = []
    for record in records:
        copy = record.copy()
        headers = record.get("headers")
        if headers is not None:
            if not isinstance(headers, dict):
                raise DecodeError("unsupported_headers_shape")
            copy["headers"] = {
                key: (
                    ["[REDACTED]"] * len(value) if isinstance(value, list) else "[REDACTED]"
                ) if key.lower() in SENSITIVE_HEADERS else value
                for key, value in headers.items()
            }
        redacted.append(copy)
    return json.dumps(redacted, separators=(",", ":"), allow_nan=False).encode("utf-8")


def declared_encoding(record):
    headers = record.get("headers")
    if not isinstance(headers, dict):
        return None
    for key, value in headers.items():
        if key.lower() != "content-encoding":
            continue
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        if isinstance(value, str) and value.lower() in ("zstd", "gzip", "br", "deflate"):
            return value.lower()
    return None


def sse_summary(body, truncated):
    parsed = malformed = 0
    for block in body.replace("\r\n", "\n").split("\n\n"):
        data = "\n".join(
            line[5:].removeprefix(" ") for line in block.splitlines() if line.startswith("data:")
        )
        if not data or data == "[DONE]":
            continue
        try:
            strict_json(data)
            parsed += 1
        except (ValueError, RecursionError):
            malformed += 1
    status = "sse_parsed" if parsed and not malformed else "sse_malformed"
    if truncated:
        status = "truncated_sse_parseable" if parsed and not malformed else "truncated_sse_malformed"
    return {"status": status, "format": "sse", "json_frames": parsed, "malformed_frames": malformed}


def body_summary(record):
    body = record.get("body")
    truncated = record.get("truncated") is True
    if not isinstance(body, str):
        return {"status": "truncated_non_string" if truncated else "non_string_or_missing"}
    try:
        parsed = strict_json(body)
    except (ValueError, RecursionError):
        encoding = declared_encoding(record)
        if encoding:
            return {
                "status": "truncated_encoded_unparsed" if truncated else "encoded_unparsed",
                "declared_content_encoding": encoding,
            }
        if body.lstrip().startswith(("event:", "data:")):
            return sse_summary(body, truncated)
        return {"status": "truncated_malformed" if truncated else "malformed"}
    result = {"status": "truncated_parseable" if truncated else "parsed"}
    if isinstance(parsed, dict):
        result["known_field_types"] = {
            key: type(parsed[key]).__name__ for key in BODY_FIELDS if key in parsed
        }
    else:
        result["json_type"] = type(parsed).__name__
    return result


def timestamp_summary(value):
    result = {"observed_type": type(value).__name__, "representation": "unrecognized"}
    if type(value) is int:
        result["representation"] = "epoch_ms_integer"
        number = value
    elif isinstance(value, str) and len(value) <= 16 and value.isascii() and value.isdecimal():
        result["representation"] = "epoch_ms_string"
        number = int(value)
    else:
        return result
    try:
        result["utc"] = datetime.fromtimestamp(number / 1000, timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        result["conversion_error"] = "timestamp_out_of_range"
    return result


class Analyzer:
    def __init__(self, limit=100000):
        self.limit = limit
        self.counts = Counter()
        self.seen = {}
        self.requests = {}

    def inspect(self, record):
        self.counts["records_received"] += 1
        event_id = record.get("event_id")
        if isinstance(event_id, str) and event_id:
            fingerprint = hashlib.sha256(
                json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
            ).digest()
            if event_id in self.seen:
                conflict = self.seen[event_id] != fingerprint
                self.counts["duplicate_conflicts" if conflict else "duplicates"] += 1
                return {"kind": "duplicate_conflict" if conflict else "duplicate"}
            if len(self.seen) >= self.limit:
                raise DecodeError("dedup_capacity_exceeded")
            self.seen[event_id] = fingerprint
        else:
            self.counts["records_without_event_id"] += 1
        kind = record.get("type")
        if kind not in ("request", "response") or "body" not in record:
            self.counts["other_records"] += 1
            return {"kind": "other"}
        self.counts[f"distinct_{kind}_records"] += 1
        result = {"kind": kind, "body": body_summary(record)}
        self.counts["body_" + result["body"]["status"]] += 1
        timestamp = record.get("@timestamp")
        result["timestamp_is_epoch_ms_integer"] = type(timestamp) is int
        result["timestamp"] = timestamp_summary(timestamp)
        result["schema_issues"] = [
            key for key, expected in (
                ("user_id", int), ("enterprise_id", int), ("endpoint", str),
                ("@timestamp", int), ("body", str), ("event_id", str),
                ("github_request_id", str),
            ) if type(record.get(key)) is not expected
        ]
        if "truncated" in record and type(record["truncated"]) is not bool:
            result["schema_issues"].append("truncated")
        if result["schema_issues"]:
            self.counts["usage_records_with_schema_issues"] += 1
        request_id = record.get("github_request_id")
        if isinstance(request_id, str) and request_id:
            if request_id not in self.requests:
                if len(self.requests) >= self.limit:
                    raise DecodeError("correlation_capacity_exceeded")
                self.requests[request_id] = Counter()
            self.requests[request_id][kind] += 1
            result["correlation"] = "available"
        else:
            self.counts["usage_records_without_request_id"] += 1
            result["correlation"] = "missing"
        return result

    def summary(self):
        return {
            "counts": dict(self.counts),
            "request_ids_with_both_types": sum(
                bool(c["request"] and c["response"]) for c in self.requests.values()
            ),
            "request_ids_request_only": sum(
                bool(c["request"] and not c["response"]) for c in self.requests.values()
            ),
            "request_ids_response_only": sum(
                bool(c["response"] and not c["request"]) for c in self.requests.values()
            ),
            "request_ids_with_multiple_same_type": sum(
                c["request"] > 1 or c["response"] > 1 for c in self.requests.values()
            ),
            "scope": "this capture only; records and correlations are not total model calls",
        }
