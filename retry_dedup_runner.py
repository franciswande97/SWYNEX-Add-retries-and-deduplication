import argparse
import csv
import json
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Dict, List, Set, Tuple
from urllib import error, request

REQUIRED_FIELDS = ("event_id", "lead_id", "segment", "status", "attempt")
ALLOWED_SEGMENTS = {"Small business", "Mid-market", "Enterprise"}
ALLOWED_STATUSES = {"open", "pending", "closed"}
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_idempotency_store(store_path: Path) -> Set[str]:
    if not store_path.exists():
        return set()
    try:
        data = json.loads(store_path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return {str(item) for item in data}
        if isinstance(data, dict) and isinstance(data.get("processed_event_ids"), list):
            return {str(item) for item in data["processed_event_ids"]}
    except json.JSONDecodeError:
        pass
    return set()


def save_idempotency_store(store_path: Path, processed_ids: Set[str]) -> None:
    store_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "updated_at": utc_now_iso(),
        "count": len(processed_ids),
        "processed_event_ids": sorted(processed_ids),
    }
    store_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def load_records(input_path: Path) -> List[dict]:
    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    suffix = input_path.suffix.lower()
    if suffix == ".csv":
        with input_path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames:
                return []
            return [dict(row) for row in reader]
    if suffix == ".json":
        raw = input_path.read_text(encoding="utf-8").strip()
        if not raw:
            return []
        data = json.loads(raw)
        if not isinstance(data, list):
            raise ValueError("JSON input must be a list of event objects.")
        return data
    raise ValueError(f"Unsupported input format: {suffix}. Use .csv or .json.")


def validate_record(record: dict) -> Tuple[bool, str]:
    """Validate required fields and constraints without silently imputing missing values."""
    if not isinstance(record, dict):
        return False, "INVALID_RECORD_TYPE"

    for field in REQUIRED_FIELDS:
        if field not in record or record[field] is None or str(record[field]).strip() == "":
            return False, f"MISSING_OR_EMPTY_{field.upper()}"

    segment = str(record["segment"]).strip()
    if segment not in ALLOWED_SEGMENTS:
        return False, "INVALID_SEGMENT"

    status = str(record["status"]).strip()
    if status not in ALLOWED_STATUSES:
        return False, "INVALID_STATUS"

    raw_attempt = record["attempt"]
    if isinstance(raw_attempt, bool):
        return False, "INVALID_ATTEMPT_TYPE"
    try:
        attempt_val = int(raw_attempt)
    except (ValueError, TypeError):
        return False, "INVALID_ATTEMPT_TYPE"

    if attempt_val < 1:
        return False, "INVALID_ATTEMPT_RANGE"

    return True, "OK"


def make_mock_handler(events_payload: List[dict], mode: str, max_failures: int):
    state: Dict[str, object] = {
        "events_fetched": 0,
        "webhooks_received": 0,
        "attempts_by_event": {},
        "lock": threading.Lock(),
    }

    class MockWebhookHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/events":
                self.send_response(404)
                self.end_headers()
                return
            with state["lock"]:
                state["events_fetched"] = int(state["events_fetched"]) + 1
            body = json.dumps(events_payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if self.path != "/webhooks/leads":
                self.send_response(404)
                self.end_headers()
                return

            content_len = int(self.headers.get("Content-Length", 0))
            raw_body = self.rfile.read(content_len) if content_len else b"{}"
            try:
                payload = json.loads(raw_body.decode("utf-8"))
            except json.JSONDecodeError:
                self.send_response(400)
                self.end_headers()
                return

            event_id = str(payload.get("event_id", ""))
            attempts_map: Dict[str, int] = state["attempts_by_event"]  # type: ignore[assignment]
            with state["lock"]:
                count = attempts_map.get(event_id, 0) + 1
                attempts_map[event_id] = count

                if mode == "transient_503" and count <= max_failures:
                    resp = b'{"error": "transient unavailable"}'
                    self.send_response(503)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.end_headers()
                    self.wfile.write(resp)
                    return

                if mode == "persistent_500":
                    resp = b'{"error": "persistent server error"}'
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.end_headers()
                    self.wfile.write(resp)
                    return

                state["webhooks_received"] = int(state["webhooks_received"]) + 1

            resp = b'{"status": "accepted"}'
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, format, *args):  # noqa: A002
            return

    return MockWebhookHandler, state


def fetch_events_from_mock(events_url: str, timeout: float) -> List[dict]:
    req = request.Request(events_url, method="GET")
    with request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, list):
            raise ValueError("Mock /events endpoint did not return a JSON list.")
        return data


def post_with_retries(
    url: str,
    payload: dict,
    max_attempts: int,
    base_delay: float,
    timeout: float,
) -> Tuple[bool, int, int, str]:
    """Return (delivered, attempts_made, retries_attempted, final_status)."""
    data = json.dumps(payload).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": str(payload["event_id"]),
    }

    last_status = "UNKNOWN_ERROR"
    for attempt in range(1, max_attempts + 1):
        req = request.Request(url, data=data, headers=headers, method="POST")
        try:
            with request.urlopen(req, timeout=timeout) as resp:
                if 200 <= resp.status < 300:
                    return True, attempt, attempt - 1, f"HTTP_{resp.status}"
                last_status = f"HTTP_{resp.status}"
                if resp.status not in RETRYABLE_STATUS_CODES:
                    return False, attempt, attempt - 1, last_status
        except error.HTTPError as exc:
            last_status = f"HTTP_{exc.code}"
            if exc.code not in RETRYABLE_STATUS_CODES:
                return False, attempt, attempt - 1, last_status
        except (error.URLError, TimeoutError) as exc:
            last_status = f"NETWORK_ERROR: {exc}"

        if attempt < max_attempts:
            time.sleep(base_delay * (2 ** (attempt - 1)))

    return False, max_attempts, max_attempts - 1, f"EXHAUSTED_{last_status}"


def run_workflow(args: argparse.Namespace) -> dict:
    input_path = Path(args.input)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    store_path = output_dir / "idempotency_store.json"
    dlq_path = output_dir / "dead_letter.jsonl"
    invalid_path = output_dir / "rejected_invalid.jsonl"
    summary_path = output_dir / f"summary_{args.run_id}.json"

    summary = {
        "run_id": args.run_id,
        "timestamp": utc_now_iso(),
        "input_file": str(input_path),
        "mode": args.mode,
        "max_attempts": args.max_attempts,
        "fetched": 0,
        "dispatched": 0,
        "duplicates_skipped": 0,
        "skipped_invalid": 0,
        "retries_attempted": 0,
        "failed_after_retries": 0,
        "webhooks_received": 0,
        "status": "OK",
    }

    try:
        records = load_records(input_path)
    except (FileNotFoundError, ValueError, json.JSONDecodeError) as exc:
        summary["status"] = f"FAILED_INPUT: {exc}"
        summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary

    if not records:
        summary["status"] = "EMPTY_INPUT"
        summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary

    handler_cls, server_state = make_mock_handler(records, args.mode, args.fail_count)
    server = HTTPServer(("127.0.0.1", 0), handler_cls)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    events_url = f"{base_url}/events"
    webhook_url = f"{base_url}/webhooks/leads"
    processed_ids = load_idempotency_store(store_path)

    try:
        fetched_records = fetch_events_from_mock(events_url, timeout=args.timeout)
        summary["fetched"] = len(fetched_records)

        for idx, record in enumerate(fetched_records, start=1):
            is_valid, reason = validate_record(record)
            if not is_valid:
                summary["skipped_invalid"] += 1
                append_jsonl(
                    invalid_path,
                    {"row": idx, "reason": reason, "record": record, "run_id": args.run_id},
                )
                continue

            event_id = str(record["event_id"]).strip()
            if event_id in processed_ids:
                summary["duplicates_skipped"] += 1
                continue

            delivered, attempts_made, retries, final_status = post_with_retries(
                url=webhook_url,
                payload=record,
                max_attempts=args.max_attempts,
                base_delay=args.base_delay,
                timeout=args.timeout,
            )
            summary["retries_attempted"] += retries

            if delivered:
                processed_ids.add(event_id)
                summary["dispatched"] += 1
            else:
                summary["failed_after_retries"] += 1
                append_jsonl(
                    dlq_path,
                    {
                        "event_id": event_id,
                        "run_id": args.run_id,
                        "attempts_made": attempts_made,
                        "final_status": final_status,
                        "timestamp": utc_now_iso(),
                        "record": record,
                    },
                )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    save_idempotency_store(store_path, processed_ids)
    summary["webhooks_received"] = int(server_state["webhooks_received"])
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Task 3: Standalone Retries and Deduplication Runner")
    parser.add_argument("--input", required=True, help="Path to CSV or JSON input file")
    parser.add_argument("--output-dir", default="outputs", help="Directory for logs and state store")
    parser.add_argument("--run-id", default="run", help="Identifier for this test run (e.g., t01)")
    parser.add_argument(
        "--mode",
        choices=["normal", "transient_503", "persistent_500"],
        default="normal",
        help="Mock downstream webhook behavior",
    )
    parser.add_argument("--max-attempts", type=int, default=3, help="Hard retry cap per event")
    parser.add_argument("--fail-count", type=int, default=2, help="Number of 503s before 202 in transient_503 mode")
    parser.add_argument("--base-delay", type=float, default=0.05, help="Initial backoff delay in seconds")
    parser.add_argument("--timeout", type=float, default=2.0, help="HTTP request timeout in seconds")
    return parser.parse_args()


if __name__ == "__main__":
    result = run_workflow(parse_args())
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["status"] in ("OK", "EMPTY_INPUT") else 1)