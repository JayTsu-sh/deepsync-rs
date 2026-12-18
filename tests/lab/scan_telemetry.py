"""Validate ClickHouse evidence from the dedicated scan lab."""
from collections import defaultdict
import json

from copy_takeover import rows, sql


def discover(cluster):
    replicas = rows(f"""SELECT _shard_num AS node, shard_num, replica_num, shard_weight, host_name, port
        FROM clusterAllReplicas('{cluster}',system.clusters)
        WHERE cluster='{cluster}' AND is_local""")
    nodes = {int(r["node"]): int(r["shard_num"]) for r in replicas}
    identities = {(int(r["shard_num"]), int(r["replica_num"])) for r in replicas}
    if (len(replicas) != 6 or len(nodes) != 6 or any(int(r["shard_weight"]) != 1 for r in replicas)
            or identities != {(s, r) for s in (1, 2) for r in (1, 2, 3)}):
        raise ValueError(f"expected two equally weighted shards with three replicas each: {replicas}")
    return replicas, nodes


def check_logs(cluster, marker, nodes):
    # 逐一验证所有副本，包括扫描分片键未选中的副本。
    rows(f"""SELECT _shard_num FROM clusterAllReplicas('{cluster}',system.one)
        SETTINGS prefer_localhost_replica=0, log_comment='{marker}'""")
    sql(f"SYSTEM FLUSH LOGS ON CLUSTER {cluster}")
    records = rows(f"""SELECT DISTINCT _shard_num AS node FROM clusterAllReplicas('{cluster}',system.query_log)
        WHERE type='QueryFinish' AND NOT is_initial_query AND log_comment='{marker}'""")
    seen = {int(r["node"]) for r in records}
    if seen != set(nodes):
        raise ValueError(f"incomplete query_log probe: expected {set(nodes)}, found {seen}")


def summarize(records, nodes, job_shard):
    queries = defaultdict(list)
    for record in records:
        queries[record["parent"]].append(record)
    if not queries:
        raise ValueError("missing extension queries")
    for query, group in queries.items():
        parents = [r for r in group if int(r["initial"])]
        children = [r for r in group if not int(r["initial"])]
        shards = {nodes[int(r["node"])] for r in children}
        # prefer_localhost_replica=0 时协调节点也会生成子查询。
        # optimize_skip_unused_shards 可能只保留作业所在分片。
        if (len(parents) != 1 or int(parents[0].get("result_rows", -1)) != 1
                or any(r["type"] != "QueryFinish" for r in group)
                or job_shard not in shards or len(shards) != len(children)
                or int(parents[0]["connections"]) != len(children)
                or any(int(r["memory"]) <= 0 for r in group)):
            raise ValueError(f"incomplete extension query evidence for {query}: {group}")
    return dict(peak_query_bytes=max(int(r["memory"]) for r in records),
                spill_parts=sum(int(r["spill_parts"]) for r in records),
                external_compressed_bytes=sum(int(r["compressed"]) for r in records),
                external_uncompressed_bytes=sum(int(r["uncompressed"]) for r in records))


def archive_queries(database, cluster, work):
    terminal = "type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing')"
    parent = f"""SELECT query_id FROM system.query_log
        WHERE {terminal} AND current_database='{database}' AND is_initial_query
        AND positionCaseInsensitive(query,'groupArraySortedIf(')>0
        AND positionCaseInsensitive(query,'top_extensions')>0"""
    records = rows(f"""SELECT _shard_num AS node, initial_query_id AS parent, is_initial_query AS initial,
        query_id, type, exception_code, result_rows, memory_usage AS memory, ProfileEvents['DistributedConnectionUsable'] AS connections,
        ProfileEvents['ExternalAggregationWritePart'] AS spill_parts,
        ProfileEvents['ExternalProcessingCompressedBytesTotal'] AS compressed,
        ProfileEvents['ExternalProcessingUncompressedBytesTotal'] AS uncompressed
        FROM clusterAllReplicas('{cluster}',system.query_log)
        WHERE {terminal} AND initial_query_id GLOBAL IN ({parent})""")
    (work / "query-log.json").write_text(json.dumps(records, indent=2))
    return records


def metrics(database, cluster, nodes, job, work):
    check_logs(cluster, database + "_end", nodes)
    records = archive_queries(database, cluster, work)
    job_shard = int(sql(f"SELECT 1 + cityHash64('{job}') % 2"))
    evidence = summarize(records, nodes, job_shard)
    topology = sql(f"""SELECT count() FROM system.query_log WHERE type='QueryFinish'
        AND current_database='{database}' AND is_initial_query
        AND positionCaseInsensitive(query,'FROM system.clusters')>0
        AND positionCaseInsensitive(query,'GROUP BY shard_num')>0""")
    return dict(topology_queries=int(topology), **evidence)


def temporary_disks(cluster, nodes):
    settings = rows(f"""SELECT _shard_num AS node, value FROM clusterAllReplicas('{cluster}',system.server_settings)
        WHERE name='tmp_policy'""")
    policies = {int(r["node"]): r["value"] for r in settings}
    records = rows(f"""SELECT _shard_num AS node, policy_name, disks
        FROM clusterAllReplicas('{cluster}',system.storage_policies)""")
    result = {}
    for row in records:
        node = int(row["node"])
        if policies.get(node) == row["policy_name"]:
            if len(row["disks"]) != 1 or node in result or row["disks"][0] == "default":
                raise ValueError(f"need one dedicated temporary disk on node {node}")
            result[node] = row["disks"][0]
    if set(result) != set(nodes):
        raise ValueError("each replica needs a dedicated ClickHouse tmp_policy for disk sampling")
    return result


def disk_free(cluster, disks):
    records = rows(f"""SELECT _shard_num AS node, name, free_space FROM clusterAllReplicas('{cluster}',system.disks)
        WHERE type='Local' SETTINGS log_queries=0""")
    free = {int(r["node"]): int(r["free_space"]) for r in records if disks.get(int(r["node"])) == r["name"]}
    if set(free) != set(disks):
        raise ValueError("missing temporary disk sample")
    return free


class DiskMonitor:
    def __init__(self, cluster, disks):
        self.cluster = cluster
        self.disks = disks
        self.start = disk_free(cluster, disks)
        self.by_node = dict.fromkeys(disks, 0)
        self.peak = 0

    def sample(self):
        current = disk_free(self.cluster, self.disks)
        used = {node: max(0, self.start[node] - current[node]) for node in self.start}
        for node, value in used.items():
            self.by_node[node] = max(self.by_node[node], value)
        self.peak = max(self.peak, sum(used.values()))
        return used
