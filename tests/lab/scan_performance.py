"""Manual full-scan A/B on an isolated lab cluster and immutable high-cardinality tree."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

from copy_takeover import rows, sql
from scan_generation_result import archived_reports, check_report

ROOT = Path(__file__).resolve().parents[2]
FILES = 60_000_000


def verify(report):
    check_report(report, "committed", failed=False)
    stats = report["final_stats"]
    assert report["scan"]["distributions_reconciled"]
    assert stats["regular_files"] == stats["regular_file_size"] == FILES
    top = stats["extension_stats"]
    assert len(top) == 21 and top[-1]["is_other"]
    assert not any(item["approximate"] for item in top)
    assert [(item["extension"], item["count"], item["total_size"], item["is_other"])
            for item in top[:-1]] == [(f"x{i:08d}", 1, 1, False) for i in range(20)]
    assert top[-1]["count"] == top[-1]["total_size"] == FILES - 20
    return stats["dirs"]


def metrics(database, cluster):
    sql(f"SYSTEM FLUSH LOGS ON CLUSTER {cluster}")
    # Match the initial queries at the coordinator. Count child queries for
    # memory and spill diagnostics only, using their parent query IDs.
    parent = f"""SELECT query_id FROM system.query_log
        WHERE type='QueryFinish' AND current_database='{database}' AND is_initial_query
        AND positionCaseInsensitive(query,'groupArraySortedIf(')>0
        AND positionCaseInsensitive(query,'top_extensions')>0"""
    record, = rows(f"""SELECT max(memory_usage) AS peak_query_bytes,
        sum(ProfileEvents['ExternalAggregationWritePart']) AS spill_parts,
        sum(ProfileEvents['ExternalProcessingCompressedBytesTotal']) AS external_compressed_bytes,
        sum(ProfileEvents['ExternalProcessingUncompressedBytesTotal']) AS external_uncompressed_bytes
        FROM clusterAllReplicas('{cluster}',system.query_log)
        WHERE type='QueryFinish' AND initial_query_id GLOBAL IN ({parent})""")
    topology = sql(f"""SELECT count() FROM system.query_log WHERE type='QueryFinish'
        AND current_database='{database}' AND is_initial_query
        AND positionCaseInsensitive(query,'FROM system.clusters')>0
        AND positionCaseInsensitive(query,'GROUP BY shard_num')>0""")
    assert int(record["peak_query_bytes"]) > 0, "missing extension query telemetry"
    return dict(topology_queries=int(topology), **{k: int(v) for k, v in record.items()})


def run(binary, source, work, cluster):
    work.mkdir()
    database = "ts_perf_" + uuid.uuid4().hex
    config = work / "scan.toml"
    config.write_text(f"""
[scan]
concurrency = 16
[database]
enabled = true
batch_size = 100000
[database.clickhouse]
mode = "cluster"
cluster = "{cluster}"
dsn = "http://127.0.0.1:8123"
database = "{database}"
username = "default"
read_timeout = 600
""")
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    sql(f"CREATE DATABASE {database} ON CLUSTER {cluster}")
    try:
        with (work / "scan.log").open("w") as log, (work / "rss.csv").open("w") as curve:
            curve.write("seconds,rss_kib\n")
            start = time.monotonic()
            command = [binary, "-c", config, "scan", "--id", "scan_perf", source]
            with subprocess.Popen(command, cwd=work, stdout=log, stderr=subprocess.STDOUT) as proc:
                try:
                    while True:
                        pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
                        if pid:
                            proc.returncode = os.waitstatus_to_exitcode(status)
                            break
                        try:
                            status_text = Path(f"/proc/{proc.pid}/status").read_text()
                            rss = re.search(r"VmRSS:\s+(\d+)", status_text)
                            if rss:
                                curve.write(f"{time.monotonic()-start:.3f},{rss[1]}\n")
                        except (FileNotFoundError, ProcessLookupError):
                            pass
                        time.sleep(0.1)
                finally:
                    if proc.returncode is None:
                        proc.kill()
                elapsed = time.monotonic() - start
                if proc.returncode:
                    raise subprocess.CalledProcessError(proc.returncode, command)
        report, = archived_reports(database, "scan_perf")
        dirs = verify(report)
        result = dict(sha256=digest, seconds=elapsed, files_per_second=FILES / elapsed,
                      entries_per_second=(FILES + dirs) / elapsed, peak_rss_mib=usage.ru_maxrss / 1024,
                      **metrics(database, cluster))
        (work / "result.json").write_text(json.dumps(result, indent=2))
        return result
    finally:
        sql(f"DROP DATABASE {database} ON CLUSTER {cluster} SYNC")


def compare(base, candidate, loss, rss, queries):
    history = json.loads((ROOT / "docs/perf/evidence/scan-performance-baseline.json").read_text())
    def full(pr, key):
        return next(r[key] for r in history[pr]["results"] if r["scenario"] == "full")

    speed = candidate["files_per_second"]
    peak = candidate["peak_rss_mib"]
    delta = 100 * (speed / base["files_per_second"] - 1)
    growth = peak - base["peak_rss_mib"]
    return dict(throughput_delta_percent=delta, rss_delta_mib=growth,
                pr135_delta_percent=100 * (speed / full("pr135", "files_per_second") - 1),
                pr137_delta_mib=peak - full("pr137", "peak_rss_mib"),
                passed=(delta >= -loss - 1e-9 and growth <= rss
                        and 1 <= candidate["topology_queries"] <= queries))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "candidate", "source", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--max-loss-percent", required=True, type=float)
    parser.add_argument("--max-rss-growth-mib", required=True, type=float)
    parser.add_argument("--max-topology-queries", required=True, type=int)
    args = parser.parse_args()
    if not __debug__ or not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", args.cluster):
        parser.error("require assertions and a simple lab cluster name")
    if not (0 <= args.max_loss_percent < 100 and math.isfinite(args.max_rss_growth_mib)
            and args.max_rss_growth_mib >= 0 and args.max_topology_queries > 0):
        parser.error("invalid gate thresholds")
    source = args.source.resolve(strict=True)
    work = args.output.resolve()
    if not source.is_dir() or work.is_relative_to(source):
        parser.error("require a read-only source directory separate from results")
    work.mkdir(parents=True)
    layout = rows(f"SELECT shard_num, count() AS n FROM system.clusters WHERE cluster='{args.cluster}' GROUP BY shard_num")
    assert len(layout) == 2 and all(int(r["n"]) == 3 for r in layout), layout
    base = run(args.base.resolve(strict=True), source, work / "base", args.cluster)
    candidate = run(args.candidate.resolve(strict=True), source, work / "candidate", args.cluster)
    result = compare(base, candidate, args.max_loss_percent, args.max_rss_growth_mib, args.max_topology_queries)
    budgets = dict(max_loss_percent=args.max_loss_percent, max_rss_growth_mib=args.max_rss_growth_mib,
                   max_topology_queries=args.max_topology_queries)
    evidence = json.dumps(dict(base=base, candidate=candidate, comparison=result, budgets=budgets,
                               layout=layout, concurrency=16, batch_size=100000, files=FILES), indent=2)
    (work / "comparison.json").write_text(evidence)
    print(evidence)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    raise SystemExit(main())
