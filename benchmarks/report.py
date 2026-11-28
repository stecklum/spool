#!/usr/bin/env python3
"""Render median tables from the per-run Chapter 56 JSON files."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import mean, median

HERE = Path(__file__).resolve().parent


def read_groups(directory):
    reports = [json.loads(path.read_text()) for path in sorted(directory.glob("*-run-*.json"))]
    groups = defaultdict(list)
    for report in reports:
        if not report["completed"]:
            continue
        for row in report["results"]:
            key = (row["scenario"], json.dumps(row["configuration"], sort_keys=True))
            groups[key].append(row)
    return reports, groups


def metric(rows, *path):
    values = []
    for row in rows:
        value = row
        for part in path:
            value = value.get(part) if isinstance(value, dict) else None
        if value is not None:
            values.append(value)
    return median(values) if values else None


def result(rows, *path):
    return metric(rows, "result", *path)


def fmt(value):
    if value is None:
        return "–"
    if isinstance(value, str):
        return value
    if isinstance(value, int) or value == int(value):
        return f"{int(value):,}".replace(",", " ")
    return f"{value:,.2f}".replace(",", " ").replace(".", ",")


def table(headers, rows):
    return "\n".join([
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---", *(["---:"] * (len(headers) - 1))]) + " |",
        *["| " + " | ".join(fmt(value) for value in row) + " |" for row in rows],
    ])


def scenario(groups, name):
    return [(group[0]["configuration"], group) for (key, _), group in groups.items() if key == name]


def hist(groups):
    rows = []
    for name in ("sqlite-historical-single-commits", "sqlite-historical-transactional-publishing"):
        for c, g in scenario(groups, name):
            rows.append((c.get("workload", "Low-Level INSERT (Kapitel 39)"), len(g),
                         result(g, "elapsedMs"), result(g, "messagesPerSecond"),
                         *(result(g, "latencyUs", tail) for tail in ("p50", "p95", "p99", "max"))))
    return table(("Workload", "Läufe", "Dauer ms", "Messages/s", "P50 µs", "P95 µs", "P99 µs", "Max µs"), rows)


def stats(groups):
    output = []
    def section(title, headers, rows):
        output.append(f"### {title}\n\n{table(headers, rows)}")

    output.append("### Historische Benchmarks erneut gemessen\n\n" + hist(groups))
    section("SQLite-Payload", ("Payload Bytes", "Läufe", "Messages/s", "MiB/s", "P50 µs", "P95 µs", "P99 µs"),
        [(c["payloadBytes"], len(g), result(g, "messagesPerSecond"), result(g, "payloadMiBPerSecond"),
          *(result(g, "latencyUs", rank) for rank in ("p50", "p95", "p99")))
         for c, g in scenario(groups, "sqlite-publish-payload-sizes")])
    section("SQLite-Receive und Complete", ("Batch", "Läufe", "Receive-Tx", "Completed/s",
            "Receive P50 µs", "Receive P95 µs", "Receive P99 µs", "Complete P99 µs"),
        [(c["batchSize"], len(g), result(g, "receiveTransactions"), result(g, "completedPerSecond"),
          *(result(g, "receiveLatencyUs", rank) for rank in ("p50", "p95", "p99")),
          result(g, "completeLatencyUs", "p99"))
         for c, g in scenario(groups, "sqlite-receive-batch-and-settlement")])
    section("SQLite-Backlog, Batch 16", ("Available", "Completed vor Lauf", "Abgelaufene TTL", "Läufe",
            "Completed/s", "Receive P50 µs", "Receive P95 µs", "Receive P99 µs", "Erster Recovery-Receive µs"),
        [(c["available"], c["historicalCompleted"], c["expiredTtl"], len(g), result(g, "completedPerSecond"),
          *(result(g, "receiveLatencyUs", rank) for rank in ("p50", "p95", "p99")),
          result(g, "firstRecoveryReceiveUs"))
         for c, g in scenario(groups, "sqlite-receive-with-large-backlog")])
    section("StorageActor-Publish", ("Producer", "Läufe", "Messages/s", "P50 µs", "P95 µs", "P99 µs"),
        [(c["producers"], len(g), result(g, "messagesPerSecond"),
          *(result(g, "latencyUs", rank) for rank in ("p50", "p95", "p99")))
         for c, g in scenario(groups, "actor-publish-concurrency")])
    section("StorageActor-Lifecycle", ("Batch", "Läufe", "Completed/s", "Drain ms", "Receive P50 µs", "Receive P95 µs", "Receive P99 µs", "Complete P99 µs"),
        [(c["batchSize"], len(g), result(g, "complete", "deliveriesPerSecond"), result(g, "drainMs"),
          *(result(g, "receive", "latencyUs", rank) for rank in ("p50", "p95", "p99")),
          result(g, "complete", "latencyUs", "p99"))
         for c, g in scenario(groups, "actor-mixed-workload")])
    section("HTTP-Profil Capacity", ("Authentifizierung", "Producer", "Läufe", "Messages/s", "P50 µs", "P95 µs", "P99 µs", "429", "Fehler"),
        [(c["authentication"], c["producers"], len(g), result(g, "messagesPerSecond"),
          *(result(g, "latencyUs", rank) for rank in ("p50", "p95", "p99")), result(g, "rateLimited"), result(g, "failed"))
         for c, g in scenario(groups, "http-publish-authentication")])
    section("HTTP-Profil Standard", ("Anwendungen", "Angebot/s", "Läufe", "Starts", "Created/s", "429", "Zu spät",
             "Kapazität Lastgenerator", "Fehler", "Created P99 µs", "429 P99 µs"),
        [(c["applications"], c["offeredPerSecond"], len(g), result(g, "counts", "submitted"),
          result(g, "createdPerSecond"), median(sum(r["result"]["counts"]["rateLimited"].values()) for r in g),
          result(g, "counts", "droppedLate"), result(g, "counts", "droppedCapacity"), result(g, "counts", "failed"),
          result(g, "createdLatencyUs", "p99"), result(g, "rejectedLatencyUs", "p99"))
         for c, g in scenario(groups, "http-rate-limit-saturation")])
    section("SDK-Lifecycle, Messfenster", ("Workload", "Läufe", "Publish/s", "Complete/s", "P50 µs", "P95 µs", "P99 µs",
             "Nach Messung bestätigt", "Drain s", "Backlog nach Drain"),
        [(c["workload"], len(g), result(g, "publish", "measuredPerSecond"), result(g, "complete", "measuredPerSecond"),
          *(result(g, "lifecycle", "latencyUs", rank) for rank in ("p50", "p95", "p99")),
          result(g, "complete", "drain"), result(g, "drainMs") / 1_000,
          median(r["resources"]["afterDrain"]["available"] + r["resources"]["afterDrain"]["leased"] for r in g))
         for c, g in scenario(groups, "sdk-end-to-end")])
    section("SDK-Bilanz", ("Workload", "Läufe", "Backlog nach Messung", "Messages gesamt", "Completed gesamt",
             "Publish-Fehler", "Receive-Fehler", "Complete-Fehler", "Erneute Reservierungen", "Offene Korrelationen"),
        [(c["workload"], len(g),
          median(r["resources"]["afterMeasurement"]["available"] + r["resources"]["afterMeasurement"]["leased"] for r in g),
          metric(g, "resources", "afterDrain", "messages"),
          metric(g, "resources", "afterDrain", "completed"),
          *(median(sum(r["result"][op]["errors"].values()) for r in g) for op in ("publish", "receive", "complete")),
          result(g, "retriedDeliveries"), result(g, "outstandingCorrelations"))
         for c, g in scenario(groups, "sdk-end-to-end")])
    section("SDK-Operationen, Messfenster", ("Workload", "Läufe", "Publish P99 µs", "Receive mit Deliveries P99 µs",
             "Leere Receives", "Leere Receives P99 µs", "Complete P99 µs"),
        [(c["workload"], len(g), result(g, "publish", "latencyUs", "p99"), result(g, "receive", "latencyUs", "p99"),
          result(g, "emptyReceive", "measured"), result(g, "emptyReceive", "latencyUs", "p99"),
          result(g, "complete", "latencyUs", "p99"))
         for c, g in scenario(groups, "sdk-end-to-end")])
    section("HTTP-Open-Loop im separaten Prozess", ("Angebot/s", "Läufe", "Starts", "Created/s", "P50 µs", "P95 µs",
             "P99 µs", "429", "Nicht gestartet", "Fehler", "Backlog nach Drain"),
        [(c["offeredPerSecond"], len(g), result(g, "counts", "submitted"), result(g, "createdPerSecond"),
          *(result(g, "createdLatencyUs", rank) for rank in ("p50", "p95", "p99")),
          median(sum(r["result"]["counts"]["rateLimited"].values()) for r in g),
          median(r["result"]["counts"]["droppedLate"] + r["result"]["counts"]["droppedCapacity"] for r in g),
          result(g, "counts", "failed"), metric(g, "resources", "afterDrain", "available"))
         for c, g in scenario(groups, "http-process-publish")])
    resources = []
    for name in ("http-process-publish", "sdk-end-to-end"):
        for c, g in scenario(groups, name):
            observed = lambda r: [s["cpuPercent"] for s in r["resources"]["samples"] if s["phase"] == "measurement"]
            resources.append((
                c.get("workload", "HTTP-Prozess, 100/s"), len(g),
                median(mean(observed(r)) for r in g if observed(r)),
                median(r["resources"]["samples"][0]["rssKiB"] for r in g) / 1024,
                median(max(s["rssKiB"] for s in r["resources"]["samples"]) for r in g) / 1024,
                median(r["resources"]["samples"][-1]["rssKiB"] for r in g) / 1024,
                metric(g, "resources", "before", "sqliteBytes") / 1024,
                metric(g, "resources", "afterMeasurement", "sqliteBytes") / 1024,
                metric(g, "resources", "afterShutdown", "sqliteBytes") / 1024,
                median(max(s["walBytes"] for s in r["resources"]["samples"]) for r in g) / 1024,
                metric(g, "resources", "afterShutdown", "walBytes") / 1024,
            ))
    section("Ressourcen des separaten Broker-Prozesses", ("Workload", "Läufe", "CPU % Ø der Samples",
             "RSS Basis MiB", "RSS Peak MiB", "RSS nach Drain MiB", "DB Basis KiB", "DB nach Messung KiB",
             "DB nach Shutdown KiB", "WAL Peak KiB", "WAL nach Shutdown KiB"), resources)
    return "\n\n".join(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results/baseline")
    parser.add_argument("--historical", action="store_true")
    args = parser.parse_args()
    reports, groups = read_groups(args.results)
    if not reports:
        parser.error("No benchmark reports found.")
    print(hist(groups) if args.historical else stats(groups))


if __name__ == "__main__":
    main()
