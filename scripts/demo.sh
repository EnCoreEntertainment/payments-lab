#!/usr/bin/env bash
# scripts/demo.sh - self-contained demo for payments-lab (ТЗ §16, §20.8, §20.10).
# Recreates the docker compose stack from scratch, runs the §16 scenario and
# writes the full transcript to docs/demo.log.
set -Eeuo pipefail

cd "$(dirname "$0")/.."
mkdir -p docs

export API_PORT="${API_PORT:-8080}"
export POSTGRES_PORT="${POSTGRES_PORT:-5432}"
export REDIS_PORT="${REDIS_PORT:-6379}"
export RABBITMQ_PORT="${RABBITMQ_PORT:-5672}"
export RABBITMQ_MANAGEMENT_PORT="${RABBITMQ_MANAGEMENT_PORT:-15672}"
export MOCK_WEBHOOK_PORT="${MOCK_WEBHOOK_PORT:-9000}"
export WORKER_METRICS_PORT="${WORKER_METRICS_PORT:-9091}"

python3 - <<'PY'
import datetime as dt
import json
import os
import shlex
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path.cwd()
LOG_PATH = ROOT / "docs" / "demo.log"
API_PORT = os.environ.get("API_PORT", "8080")
MOCK_PORT = os.environ.get("MOCK_WEBHOOK_PORT", "9000")
WORKER_METRICS_PORT = os.environ.get("WORKER_METRICS_PORT", "9091")
API_BASE = f"http://localhost:{API_PORT}"
MOCK_BASE = f"http://localhost:{MOCK_PORT}"
WORKER_METRICS_BASE = f"http://localhost:{WORKER_METRICS_PORT}"
API_KEYS = os.environ.get("API_KEYS", "demo")
API_KEY = next((k.strip() for k in API_KEYS.split(",") if k.strip()), "demo")
START_DATE = dt.datetime.now(dt.timezone.utc).date().isoformat()
RUN_STARTED = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Tee:
    def __init__(self, path: Path):
        self._file = open(path, "w", encoding="utf-8")

    def write(self, data):
        sys.__stdout__.write(data)
        self._file.write(data)
        self._file.flush()
        return len(data)

    def flush(self):
        sys.__stdout__.flush()
        self._file.flush()


tee = Tee(LOG_PATH)
sys.stdout = tee
sys.stderr = tee


def section(title: str):
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def fail(message: str):
    raise AssertionError(message)


def compose_env():
    env = os.environ.copy()
    env.setdefault("API_PORT", API_PORT)
    env.setdefault("MOCK_WEBHOOK_PORT", MOCK_PORT)
    env.setdefault("WORKER_METRICS_PORT", WORKER_METRICS_PORT)
    return env


def run_cmd(args, quiet=False):
    cmd = ["docker", "compose"] + args
    print("$ " + " ".join(shlex.quote(part) for part in cmd))
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT),
        env=compose_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    output = proc.stdout.strip()
    if output and not quiet:
        for line in output.splitlines():
            print("  " + line)
    if proc.returncode != 0:
        fail(f"command failed ({proc.returncode}): {' '.join(cmd)}\n{output}")
    return output


def http_raw(method: str, url: str, headers=None, data=None, timeout=15):
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def pretty(raw: bytes) -> str:
    try:
        obj = json.loads(raw.decode("utf-8"))
    except Exception:
        return raw.decode("utf-8", errors="replace")
    return json.dumps(obj, ensure_ascii=False, indent=2)


def show_response(status: int, raw: bytes):
    print(f"<- HTTP {status}")
    print(pretty(raw))


def api(method: str, path: str, *, body=None, raw_body=None, key=None, headers=None,
        expect=None, quiet=False):
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    elif raw_body is not None:
        data = raw_body
    if path.startswith("/metrics") or path.startswith("/healthz") or path.startswith("/readyz"):
        pass
    else:
        hdrs["X-Api-Key"] = API_KEY
    if key is not None:
        hdrs["Idempotency-Key"] = key
    if not quiet:
        key_note = f" (Idempotency-Key: {key})" if key else ""
        print(f"-> {method} {path}{key_note}")
    status, raw, _ = http_raw(method, API_BASE + path, headers=hdrs, data=data)
    if not quiet:
        show_response(status, raw)
    if expect is not None and status != expect:
        fail(f"{method} {path}: expected HTTP {expect}, got {status}: {raw.decode('utf-8', 'replace')}")
    return status, raw


def api_json(method: str, path: str, *, expect=None, **kwargs):
    status, raw = api(method, path, expect=expect, **kwargs)
    return status, json.loads(raw.decode("utf-8")), raw


def mock_get(path: str):
    status, raw, _ = http_raw("GET", MOCK_BASE + path)
    if status != 200:
        fail(f"GET {MOCK_BASE + path}: HTTP {status}: {raw!r}")
    return json.loads(raw.decode("utf-8"))


def wait_http(url: str, timeout: float, what: str):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, raw, _ = http_raw("GET", url, timeout=3)
            if status == 200:
                return
            last = f"HTTP {status}"
        except Exception as exc:  # connection refused while containers start
            last = str(exc)
        time.sleep(0.5)
    fail(f"timed out after {timeout}s waiting for {what} at {url} (last: {last})")


def metric_lines(text: str, prefixes):
    lines = []
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        if any(line.startswith(prefix) for prefix in prefixes):
            lines.append(line)
    return "\n".join(lines)


def create_account(owner_type: str):
    _, acc, raw = api_json("POST", "/v1/accounts", expect=201, body={
        "owner_type": owner_type,
        "currency": "RUB",
    })
    return acc


def create_payment(key: str, merchant_id: str, customer_id: str, amount_minor: int,
                   description: str, expect=201, quiet=False):
    body = {
        "merchant_id": merchant_id,
        "customer_id": customer_id,
        "amount_minor": amount_minor,
        "currency": "RUB",
        "description": description,
        "metadata": {"source": "demo", "key": key},
    }
    payload = json.dumps(body).encode("utf-8")
    headers = {"X-Api-Key": API_KEY, "Idempotency-Key": key, "Content-Type": "application/json"}
    if not quiet:
        print(f"-> POST /v1/payments (Idempotency-Key: {key}) amount_minor={amount_minor}")
    status, raw, _ = http_raw("POST", API_BASE + "/v1/payments", headers=headers, data=payload)
    if not quiet:
        show_response(status, raw)
    if expect is not None and status != expect:
        fail(f"create payment {key}: expected {expect}, got {status}: {raw.decode('utf-8', 'replace')}")
    return status, json.loads(raw.decode("utf-8")), raw, payload


def capture_payment(payment_id: str, expect=200, quiet=False):
    headers = {"X-Api-Key": API_KEY}
    if not quiet:
        print(f"-> POST /v1/payments/{payment_id}/capture")
    status, raw, _ = http_raw("POST", API_BASE + f"/v1/payments/{payment_id}/capture", headers=headers)
    if not quiet:
        show_response(status, raw)
    if expect is not None and status != expect:
        fail(f"capture {payment_id}: expected {expect}, got {status}: {raw.decode('utf-8', 'replace')}")
    return status, json.loads(raw.decode("utf-8")), raw


def create_and_capture(key: str, merchant_id: str, customer_id: str, amount_minor: int):
    _, pay, _, _ = create_payment(key, merchant_id, customer_id, amount_minor,
                                  f"Reconciliation fixture {key}", expect=201, quiet=True)
    _, captured, _ = capture_payment(pay["id"], expect=200, quiet=True)
    if captured["status"] != "captured" or captured["captured_minor"] != amount_minor:
        fail(f"capture fixture {key}: unexpected payment {captured}")
    return captured


def upload_statement():
    data = (ROOT / "testdata" / "statement.csv").read_bytes()
    today = dt.datetime.now(dt.timezone.utc).date().isoformat()
    boundary = "----paymentslab" + uuid.uuid4().hex
    parts = []

    def add_field(name, value):
        parts.append(f"--{boundary}\r\n".encode())
        parts.append(f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode())
        parts.append(value.encode("utf-8") + b"\r\n")

    add_field("period_from", START_DATE)
    add_field("period_to", today)
    parts.append(f"--{boundary}\r\n".encode())
    parts.append(b'Content-Disposition: form-data; name="file"; filename="statement.csv"\r\n')
    parts.append(b"Content-Type: text/csv\r\n\r\n")
    parts.append(data + b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())
    body = b"".join(parts)
    headers = {
        "X-Api-Key": API_KEY,
        "Content-Type": f"multipart/form-data; boundary={boundary}",
    }
    print(f"-> POST /v1/reconciliations (multipart field=file testdata/statement.csv, period_from={START_DATE}, period_to={today})")
    status, raw, _ = http_raw("POST", API_BASE + "/v1/reconciliations", headers=headers, data=body)
    return status, raw


def main():
    print(f"payments-lab demo started at {RUN_STARTED}")
    print(f"API: {API_BASE}  mock-webhook: {MOCK_BASE}  worker metrics: {WORKER_METRICS_BASE}")

    # ------------------------------------------------------------------
    section("0. Recreate the stack from scratch (docker compose down -v; up -d --build)")
    run_cmd(["down", "-v", "--remove-orphans"])
    run_cmd(["up", "-d", "--build"])
    print("Waiting for /healthz and /readyz (API), mock-webhook and worker...")
    wait_http(API_BASE + "/healthz", 240, "API /healthz")
    wait_http(API_BASE + "/readyz", 120, "API /readyz")
    wait_http(MOCK_BASE + "/healthz", 120, "mock-webhook /healthz")
    wait_http(WORKER_METRICS_BASE + "/healthz", 120, "worker /healthz")
    status, raw = api("GET", "/healthz", expect=200)
    status, raw = api("GET", "/readyz", expect=200)

    # ------------------------------------------------------------------
    section("1. Create merchant, customer and their accounts")
    merchant = create_account("merchant")
    customer = create_account("customer")
    print(f"merchant account id: {merchant['id']}")
    print(f"customer account id: {customer['id']}")
    _, mbal, raw = api_json("GET", f"/v1/accounts/{merchant['id']}", expect=200)
    print(f"merchant balance_minor: {mbal['balance_minor']}")
    _, cbal, raw = api_json("GET", f"/v1/accounts/{customer['id']}", expect=200)
    print(f"customer balance_minor: {cbal['balance_minor']}")

    # ------------------------------------------------------------------
    section("2. POST /v1/payments twice with the same Idempotency-Key -> one payment, identical response")
    key = "demo-pay-1"
    _, pay1, raw1, payload = create_payment(key, merchant["id"], customer["id"], 10000,
                                             "Demo payment for capture/refund/ledger", expect=201)
    _, pay2, raw2, _ = create_payment(key, merchant["id"], customer["id"], 10000,
                                       "Demo payment for capture/refund/ledger", expect=201)
    if pay1["id"] != pay2["id"]:
        fail("idempotent replay returned a different payment id")
    if raw1 != raw2:
        fail("idempotent replay response bodies differ")
    print(f"idempotent replay: same payment id {pay1['id']}, response bodies byte-identical: {raw1 == raw2}")
    main_payment_id = pay1["id"]

    # ------------------------------------------------------------------
    section("3. 50 parallel identical POST /v1/payments -> one payment")
    parallel_key = "demo-parallel-50"
    parallel_body = {
        "merchant_id": merchant["id"],
        "customer_id": customer["id"],
        "amount_minor": 2500,
        "currency": "RUB",
        "description": "Concurrent idempotency demo",
        "metadata": {"source": "demo", "parallel": 50},
    }
    parallel_payload = json.dumps(parallel_body).encode("utf-8")
    headers = {
        "X-Api-Key": API_KEY,
        "Idempotency-Key": parallel_key,
        "Content-Type": "application/json",
    }
    n = 50
    barrier = threading.Barrier(n)

    def worker(_):
        barrier.wait()
        return http_raw("POST", API_BASE + "/v1/payments", headers=headers, data=parallel_payload, timeout=30)

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(worker, range(n)))
    statuses = [r[0] for r in results]
    bodies = [r[1] for r in results]
    ids = {json.loads(b.decode("utf-8"))["id"] for s, b, _ in results if s == 201}
    print(f"50 parallel requests: statuses={sorted(set(statuses))} (counts: 201={statuses.count(201)}), unique payment ids={len(ids)}, unique response bodies={len(set(bodies))}")
    if statuses != [201] * n:
        fail(f"not all parallel requests returned 201: {statuses}")
    if len(ids) != 1 or len(set(bodies)) != 1:
        fail("parallel idempotent requests created more than one payment or returned different responses")
    parallel_pay = json.loads(bodies[0].decode("utf-8"))
    print(f"parallel payment: id={parallel_pay['id']} provider_ref={parallel_pay['provider_ref']} status={parallel_pay['status']}")

    # ------------------------------------------------------------------
    section("4. Capture, partial refund 4000, attempt to refund 7000 more -> 409")
    _, captured, _ = capture_payment(main_payment_id, expect=200)
    if captured["status"] != "captured" or captured["captured_minor"] != 10000 or captured["fee_minor"] != 300:
        fail(f"unexpected capture result: {captured}")
    print(f"captured: status={captured['status']} amount_minor={captured['amount_minor']} captured_minor={captured['captured_minor']} fee_minor={captured['fee_minor']}")

    status, refund_body, raw = api_json("POST", f"/v1/payments/{main_payment_id}/refund",
                                        key="demo-refund-partial-1",
                                        body={"amount_minor": 4000, "reason": "partial refund demo"},
                                        expect=201)
    if refund_body["payment"]["status"] != "partially_refunded" or refund_body["payment"]["refunded_minor"] != 4000:
        fail(f"unexpected partial refund result: {refund_body}")
    if refund_body["refund"]["status"] != "succeeded":
        fail(f"unexpected refund status: {refund_body}")
    print(f"partial refund: refunded_minor={refund_body['payment']['refunded_minor']} remaining={10000 - 4000} external_ref={refund_body['refund']['external_ref']}")

    status, raw = api("POST", f"/v1/payments/{main_payment_id}/refund", key="demo-refund-too-much-1",
                      body={"amount_minor": 7000, "reason": "exceeds remaining"},
                      expect=409)
    err = json.loads(raw.decode("utf-8"))
    if err.get("error", {}).get("code") != "insufficient_funds":
        fail(f"expected insufficient_funds, got {err}")
    print("refund 7000 rejected as expected: 409 insufficient_funds")

    # ------------------------------------------------------------------
    section("5. Payment ledger entries and trial balance")
    _, ledger, raw = api_json("GET", f"/v1/payments/{main_payment_id}/ledger", expect=200)
    print(f"payment ledger journals: {len(ledger['journals'])}")
    for journal in ledger["journals"]:
        print(f"  journal kind={journal['kind']} idempotency_key={journal['idempotency_key']} entries={len(journal['entries'])}")
        for entry in journal["entries"]:
            print(f"    {entry['direction']:6s} {entry['amount_minor']:>8d} {entry['currency']} {entry['account_code']}")
    _, tb, raw = api_json("GET", "/v1/ledger/trial-balance", expect=200)
    print(f"trial balance: balanced={tb['balanced']} total_debit_minor={tb['total_debit_minor']} total_credit_minor={tb['total_credit_minor']} difference_minor={tb['difference_minor']}")
    if not tb["balanced"] or tb["difference_minor"] != 0:
        fail(f"trial balance is not balanced: {tb}")
    _, mbal, raw = api_json("GET", f"/v1/accounts/{merchant['id']}", expect=200)
    print(f"merchant balance after capture and partial refund: {mbal['balance_minor']} (10000 - 300 fee - 4000 refund)")
    if mbal["balance_minor"] != 5700:
        fail(f"unexpected merchant balance {mbal['balance_minor']}")

    # ------------------------------------------------------------------
    section("6. Reconciliation with testdata/statement.csv (deterministic fixtures from ТЗ §20.8)")
    fixture_names = [
        ("recon-pay-matched", 5000),
        ("recon-pay-refunded", 2000),
        ("recon-pay-missing-provider", 2500),
        ("recon-pay-amount-mismatch", 3000),
        ("recon-pay-status-mismatch", 4500),
        ("recon-pay-duplicate", 1200),
    ]
    for fkey, amount in fixture_names:
        captured_fixture = create_and_capture(fkey, merchant["id"], customer["id"], amount)
        line = f"  {fkey}: amount_minor={amount} provider_ref={captured_fixture['provider_ref']} status={captured_fixture['status']}"
        if fkey == "recon-pay-refunded":
            _, refund_fixture, _ = api_json("POST", f"/v1/payments/{captured_fixture['id']}/refund",
                                            key="recon-refund-1",
                                            body={"amount_minor": 500, "reason": "recon fixture"},
                                            expect=201)
            ext = refund_fixture["refund"]["external_ref"]
            if ext != "ref_ab583ea3ba9d602d":
                fail(f"unexpected fixture refund external_ref: {ext}")
            line += f" + refund 500 external_ref={ext}"
        print(line)

    status, raw = upload_statement()
    show_response(status, raw)
    if status != 201:
        fail(f"expected 201 for new statement, got {status}")
    report = json.loads(raw.decode("utf-8"))
    summary = report["summary"]
    expected = {
        "matched": 4,
        "duplicate_in_statement": 1,
        "missing_in_internal": 1,
        "missing_in_provider": 3,  # recon-pay-missing-provider + demo-pay-1 + its partial refund
        "amount_mismatch": 1,
        "status_mismatch": 1,
    }
    print(f"reconciliation batch id: {report['id']}")
    print("reconciliation summary:")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"items_total: {report['items_total']}")
    print("examples by classification:")
    for cls in ["matched", "duplicate_in_statement", "missing_in_internal",
                "missing_in_provider", "amount_mismatch", "status_mismatch"]:
        examples = report["examples"].get(cls, [])
        refs = ", ".join(str(ex.get("external_ref")) for ex in examples)
        print(f"  {cls}: count={summary.get(cls, 0)} examples=[{refs}]")
    if summary != expected:
        fail(f"unexpected reconciliation summary: {summary}, expected {expected}")
    if report["items_total"] != 11:
        fail(f"unexpected items_total: {report['items_total']}")
    if not any(str(ex.get("external_ref")) == "ref_ab583ea3ba9d602d" for ex in report["examples"]["matched"]):
        fail("fixture refund ref_ab583ea3ba9d602d is not matched")

    # ------------------------------------------------------------------
    section("7. Stop mock-webhook, create payment -> 5 consumer attempts -> DLQ; start mock and redrive -> delivered")
    run_cmd(["stop", "mock-webhook"])
    dlq_key = "demo-dlq-pay-1"
    _, dlq_pay, _, _ = create_payment(dlq_key, merchant["id"], customer["id"], 1500,
                                      "Demo payment for DLQ/redrive", expect=201)
    _, dlq_captured, _ = capture_payment(dlq_pay["id"], expect=200)
    dlq_payment_id = dlq_captured["id"]
    print(f"created and captured payment {dlq_payment_id} while mock-webhook is stopped")

    print("waiting for outbox relay + consumer retries (1s, 2s, 4s, 8s) to exhaust 5 attempts...")
    deadline = time.time() + 90
    dlq_item = None
    while time.time() < deadline:
        status, dlq_payload, raw = api_json("GET", "/v1/dlq?limit=100&offset=0", expect=200, quiet=True)
        for item in dlq_payload["items"]:
            payload = item.get("payload") or {}
            data = payload.get("data") if isinstance(payload, dict) else None
            data = data if isinstance(data, dict) else {}
            if (item.get("source") == "consumer" and item.get("event_type") == "payment.captured"
                    and (item.get("aggregate_id") == dlq_payment_id
                         or payload.get("aggregate_id") == dlq_payment_id
                         or data.get("payment_id") == dlq_payment_id)):
                dlq_item = item
                break
        if dlq_item:
            break
        time.sleep(1)
    if dlq_item is None:
        fail("timed out waiting for consumer DLQ item")
    print("DLQ item recorded after consumer retries:")
    print(json.dumps({
        "event_id": dlq_item["event_id"],
        "source": dlq_item["source"],
        "event_type": dlq_item["event_type"],
        "aggregate_id": dlq_item["aggregate_id"],
        "attempts": dlq_item["attempts"],
        "last_error": dlq_item["last_error"],
    }, ensure_ascii=False, indent=2))
    if dlq_item["attempts"] != 5:
        fail(f"expected 5 attempts in DLQ item, got {dlq_item['attempts']}")
    dlq_event_id = dlq_item["event_id"]

    print("starting mock-webhook again and waiting for health...")
    run_cmd(["start", "mock-webhook"])
    wait_http(MOCK_BASE + "/healthz", 60, "mock-webhook /healthz")
    before = mock_get("/_admin/stats")
    print(f"mock-webhook stats before redrive: deliveries_count={before['deliveries_count']} unique_effects={before['unique_effects']}")

    status, raw = api("POST", f"/v1/dlq/{dlq_event_id}/redrive", expect=200)
    redrive_body = json.loads(raw.decode("utf-8"))
    if redrive_body.get("source") != "consumer" or redrive_body.get("status") != "requeued":
        fail(f"unexpected redrive response: {redrive_body}")

    print("waiting for redriven event to be delivered and accepted by mock-webhook...")
    deadline = time.time() + 45
    accepted = None
    while time.time() < deadline:
        stats = mock_get("/_admin/stats")
        for item in stats["accepted"]:
            if item["event_id"] == dlq_event_id:
                accepted = item
                break
        if accepted:
            break
        time.sleep(0.5)
    if accepted is None:
        fail("timed out waiting for redriven webhook delivery")
    stats = mock_get("/_admin/stats")
    print("mock-webhook accepted:")
    print(json.dumps(accepted, ensure_ascii=False, indent=2))
    print(f"mock-webhook stats after redrive: deliveries_count={stats['deliveries_count']} unique_effects={stats['unique_effects']} effects={json.dumps(stats['effects'])}")
    _, dlq_after, raw = api_json("GET", "/v1/dlq?limit=100&offset=0", expect=200)
    print(f"DLQ after redrive: total={dlq_after['total']} items={len(dlq_after['items'])}")
    if dlq_after["total"] != 0:
        fail(f"expected empty DLQ after redrive, got {dlq_after}")
    if dlq_event_id not in stats["effects"]:
        fail("mock-webhook did not record the redriven event")

    # Wait for the worker's periodic metrics refresh to observe the empty DLQ.
    deadline = time.time() + 15
    while time.time() < deadline:
        w_status, w_raw, _ = http_raw("GET", WORKER_METRICS_BASE + "/metrics")
        if w_status == 200 and any(line.startswith("dlq_size 0") for line in w_raw.decode("utf-8").splitlines()):
            break
        time.sleep(0.5)

    # ------------------------------------------------------------------
    section("8. Metrics snapshot")
    status, raw = api("GET", "/metrics", headers={"X-Api-Key": ""}, quiet=True)
    if status != 200:
        fail(f"GET /metrics failed: {status}")
    print("API /metrics (selected):")
    print(metric_lines(raw.decode("utf-8"), [
        "payments_total", "refunds_total", "idempotent_replays_total",
        "outbox_attempts_total", "outbox_lag_seconds", "dlq_size",
    ]))
    status, raw, _ = http_raw("GET", WORKER_METRICS_BASE + "/metrics")
    if status != 200:
        fail(f"GET worker /metrics failed: {status}")
    print()
    print("worker /metrics (selected):")
    print(metric_lines(raw.decode("utf-8"), [
        "outbox_lag_seconds", "dlq_size", "outbox_attempts_total",
    ]))

    print()
    print("DEMO COMPLETED SUCCESSFULLY")


try:
    main()
except Exception:
    print()
    print("DEMO FAILED")
    traceback.print_exc()
    sys.exit(1)
PY
