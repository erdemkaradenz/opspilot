"""
Faz 5 — Bağımlılıksız Asenkron Yük, Duplicate Burst & KEDA Ölçeklenme Ölçüm Aracı.

Kullanım:
    poetry run python scripts/load_and_chaos_bench.py \
        --base-url https://ca-opspilot-api.ashysea-27d0cd57.italynorth.azurecontainerapps.io

Neden ayrı ağır araç (Locust/k6) yerine saf httpx+asyncio?
- Sıfır ek bağımlılık (mevcut Poetry ortamıyla her makinede tek komutla koşar).
- Hem HTTP katmanını (p50/p95/p99, throughput, 429 shield) hem de asenkron Event Hubs ->
  KEDA 0->N worker -> Postgres uçtan uca gecikmesini + duplicate burst tekilleştirmesini
  tek oturumda gerçek kanıtla ölçer.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import time
import uuid
from collections import Counter
from dataclasses import dataclass

import httpx


@dataclass
class TenantCtx:
    org_id: str
    token: str
    service_id: str
    fingerprint: str

    @property
    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 2)


def _summarize(latencies_ms: list[float], statuses: list[int], elapsed_s: float) -> dict:
    counts = dict(sorted(Counter(statuses).items()))
    total = len(statuses)
    err_5xx = sum(1 for s in statuses if s >= 500 or s == 0)
    return {
        "total_requests": total,
        "elapsed_s": round(elapsed_s, 3),
        "throughput_rps": round(total / elapsed_s, 2) if elapsed_s > 0 else 0.0,
        "p50_ms": _percentile(latencies_ms, 50),
        "p95_ms": _percentile(latencies_ms, 95),
        "p99_ms": _percentile(latencies_ms, 99),
        "max_ms": round(max(latencies_ms), 2) if latencies_ms else 0.0,
        "status_counts": counts,
        "server_error_rate_pct": round((err_5xx / total) * 100.0, 2) if total else 0.0,
    }


async def _timed_request(
    client: httpx.AsyncClient, method: str, path: str, **kwargs
) -> tuple[int, float, httpx.Response | None]:
    t0 = time.perf_counter()
    try:
        resp = await client.request(method, path, **kwargs)
        return resp.status_code, (time.perf_counter() - t0) * 1000.0, resp
    except httpx.HTTPError:
        return 0, (time.perf_counter() - t0) * 1000.0, None


async def run_benchmark(
    base_url: str,
    *,
    num_tenants: int = 4,
    events_per_tenant: int = 5,
    read_requests: int = 60,
    keda_timeout_s: float = 90.0,
) -> dict:
    run_tag = uuid.uuid4().hex[:8]
    results: dict = {"base_url": base_url, "run_tag": run_tag}

    async with httpx.AsyncClient(
        base_url=base_url.rstrip("/"),
        timeout=httpx.Timeout(30.0, connect=15.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=50),
    ) as client:
        # 0. Ön sağlık kontrolü (scale-to-zero cold-start'ı ısıt ve ölç)
        t_cold = time.perf_counter()
        ready_status, ready_ms, ready_resp = 0, 0.0, None
        for _ in range(4):
            ready_status, ready_ms, ready_resp = await _timed_request(
                client, "GET", "/health/ready"
            )
            if ready_status == 200:
                break
            await asyncio.sleep(3.0)
        results["warmup_ready"] = {
            "status": ready_status,
            "latency_ms": round(ready_ms, 2),
            "total_warmup_s": round(time.perf_counter() - t_cold, 2),
            "body": ready_resp.json() if ready_resp and ready_status == 200 else None,
        }
        if ready_status != 200:
            raise RuntimeError(f"/health/ready failed: HTTP {ready_status}")

        # 1. Kiracı & servis kurulumu (IP bazlı 5/dk register limitine uyumlu)
        tenants: list[TenantCtx] = []
        for idx in range(num_tenants):
            reg = await client.post(
                "/auth/register",
                json={
                    "org_name": f"BenchOrg-{run_tag}-{idx}",
                    "email": f"bench-{run_tag}-{idx}@opspilot.test",
                    "password": f"B3nch!Pass-{run_tag}-{idx}",
                },
            )
            if reg.status_code != 201:
                raise RuntimeError(f"Register failed ({idx}): {reg.status_code} {reg.text}")
            tok = reg.json()
            hdr = {"Authorization": f"Bearer {tok['access_token']}"}
            svc = await client.post(
                "/services",
                headers=hdr,
                json={
                    "name": f"checkout-svc-{idx}",
                    "environment": "prod",
                    "owner": "sre-bench",
                },
            )
            if svc.status_code != 201:
                raise RuntimeError(f"Service create failed ({idx}): {svc.status_code}")
            tenants.append(
                TenantCtx(
                    org_id=tok["org_id"],
                    token=tok["access_token"],
                    service_id=svc.json()["id"],
                    fingerprint=f"chaos-burst-{run_tag}-{idx}",
                )
            )

        # 2. Faz A — Eşzamanlı Multi-Tenant Telemetri Alımı (Duplicate Burst + Event Hubs)
        ingest_tasks = []
        for t in tenants:
            for seq in range(events_per_tenant):
                ingest_tasks.append(
                    _timed_request(
                        client,
                        "POST",
                        "/telemetry/events",
                        headers=t.headers,
                        json={
                            "tenant_id": t.org_id,
                            "service_id": t.service_id,
                            "type": "ERROR",
                            "fingerprint": t.fingerprint,
                            "payload": {"seq": seq, "run": run_tag, "err": "db pool timeout"},
                        },
                    )
                )

        t_ingest_start = time.perf_counter()
        ingest_out = await asyncio.gather(*ingest_tasks)
        ingest_elapsed = time.perf_counter() - t_ingest_start
        results["telemetry_ingestion_burst"] = _summarize(
            [lat for _, lat, _ in ingest_out],
            [st for st, _, _ in ingest_out],
            ingest_elapsed,
        )

        # 2b. Rate-Limit Kalkanı Doğrulaması (Tenant 0 için 6. istek HTTP 429 vermeli)
        rl_status, rl_ms, _ = await _timed_request(
            client,
            "POST",
            "/telemetry/events",
            headers=tenants[0].headers,
            json={
                "tenant_id": tenants[0].org_id,
                "service_id": tenants[0].service_id,
                "type": "ERROR",
                "fingerprint": tenants[0].fingerprint,
                "payload": {"seq": 999},
            },
        )
        results["rate_limit_shield_check"] = {
            "expected_status": 429,
            "actual_status": rl_status,
            "latency_ms": round(rl_ms, 2),
            "passed": rl_status == 429,
        }

        # 3. Faz B — Eşzamanlı Kimlikli Okuma Yükü (GET /incidents)
        read_tasks = [
            _timed_request(
                client,
                "GET",
                "/incidents?limit=20",
                headers=tenants[i % len(tenants)].headers,
            )
            for i in range(read_requests)
        ]
        t_read_start = time.perf_counter()
        read_out = await asyncio.gather(*read_tasks)
        read_elapsed = time.perf_counter() - t_read_start
        results["authenticated_read_load"] = _summarize(
            [lat for _, lat, _ in read_out],
            [st for st, _, _ in read_out],
            read_elapsed,
        )

        # 4. Faz C — KEDA 0->N Ölçeklenme & Canlı Duplicate Burst Tekilleştirme Kanıtı
        primary = tenants[0]
        poll_deadline = t_ingest_start + keda_timeout_s
        first_seen_s: float | None = None
        all_evidences_s: float | None = None
        matching_incidents = 0
        evidence_count = 0
        cross_tenant_leak = False

        while time.perf_counter() < poll_deadline:
            inc_resp = await client.get("/incidents?limit=50", headers=primary.headers)
            if inc_resp.status_code == 200:
                items = inc_resp.json()
                # Kiracı izolasyonu doğrulaması: dönen tüm olaylar primary.org_id'ye ait olmalı
                if any(item.get("org_id") != primary.org_id for item in items):
                    cross_tenant_leak = True
                matched = [
                    item for item in items if item.get("fingerprint") == primary.fingerprint
                ]
                matching_incidents = len(matched)
                if matched:
                    if first_seen_s is None:
                        first_seen_s = round(time.perf_counter() - t_ingest_start, 2)
                    detail_resp = await client.get(
                        f"/incidents/{matched[0]['id']}?evidence_limit=50",
                        headers=primary.headers,
                    )
                    if detail_resp.status_code == 200:
                        evidence_count = len(detail_resp.json().get("evidences", []))
                        if (
                            matching_incidents == 1
                            and evidence_count >= events_per_tenant
                        ):
                            all_evidences_s = round(
                                time.perf_counter() - t_ingest_start, 2
                            )
                            break
            await asyncio.sleep(2.0)

        results["keda_and_duplicate_burst_e2e"] = {
            "expected_incidents": 1,
            "actual_incidents": matching_incidents,
            "expected_evidences": events_per_tenant,
            "actual_evidences": evidence_count,
            "first_incident_visible_s": first_seen_s,
            "all_evidences_persisted_s": all_evidences_s,
            "cross_tenant_leak_detected": cross_tenant_leak,
            "dedup_passed": (
                matching_incidents == 1
                and evidence_count == events_per_tenant
                and not cross_tenant_leak
            ),
        }

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="OpsPilot Load & Chaos Benchmark")
    parser.add_argument(
        "--base-url",
        default="https://ca-opspilot-api.ashysea-27d0cd57.italynorth.azurecontainerapps.io",
    )
    parser.add_argument("--tenants", type=int, default=4)
    parser.add_argument("--events-per-tenant", type=int, default=5)
    parser.add_argument("--read-requests", type=int, default=60)
    parser.add_argument("--keda-timeout", type=float, default=90.0)
    args = parser.parse_args()

    report = asyncio.run(
        run_benchmark(
            args.base_url,
            num_tenants=args.tenants,
            events_per_tenant=args.events_per_tenant,
            read_requests=args.read_requests,
            keda_timeout_s=args.keda_timeout,
        )
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
