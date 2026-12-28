"""Export Nightly coverage owners. Suite rows are not individual test counts."""
import csv
from itertools import product
from pathlib import Path
import sys

import nightly

LAB = Path(__file__).resolve().parent.parent


def existing():
    profiles = (LAB/"run-single-process-matrix.sh").read_text().split("profiles=(", 1)[1].split(")", 1)[0].split()
    for src, dst in product(profiles, repeat=2):
        yield "run-single-process-matrix.sh", f"{src}__{dst}", "单进程传输与回读", f"{src}->{dst}"
    backends = (LAB/"run-e2e.sh").read_text().split("backends=(", 1)[1].split(")", 1)[0].split()
    for src, dst in product(backends, repeat=2):
        yield "run-e2e.sh", f"{src}-to-{dst}", "全量迁移及完整性", f"{src}->{dst}"
    for src in backends:
        yield "run-e2e.sh", f"incremental-{src}", "增量迁移与内容散列", f"{src}->{src}"
    for name, scope, path in [
        ("incremental-scan-generation", "增量失败、代次及重试", "local"),
        ("incremental-scan-rename-nfs41", "重命名扫描", "nfs41"), ("local-filter", "迁移过滤", "local->local")
    ]:
        yield "run-e2e.sh", name, scope, path
    for phase, name in zip(("全量扫描", "增量扫描", "断点续扫"), ("full", "incremental", "recovered")):
        yield "scan_generation_result.py", "extension-" + name, phase + "、回调及 CH", "local"


def write(out):
    rows = csv.writer(out)
    rows.writerow(["范围", "入口", "编号或场景", "覆盖", "路径", "数据集", "验证项", "实跑状态"])
    for script, name, scope, path in existing():
        rows.writerow(["已有", script, name, scope, path, "原脚本夹具", scope, "查原作业"])
    for script, scope in [("s3_complete.py", "S3 完成与清理"), ("hdfs_lab.py", "HDFS 配置与传输"),
                          ("copy_takeover.py", "多分片接管"), ("copy_independent_failures.py", "独立失败及回调")]:
        rows.writerow(["已有套件汇总", script, "", scope, "", "原脚本夹具", scope, "查原作业"])
    for c in nightly.engine.load_cases():
        extra = c.source == "manifest/protocol-lisa.json"
        rows.writerow(["本次补缺" if extra else "保留", c.source, c.id, c.raw["title"],
                       ",".join(c.keywords["protocol_path"]), ",".join(c.keywords["dataset"]),
                       ",".join(c.keywords["verify"]), "查本轮 verdict"])


if __name__ == "__main__":
    write(sys.stdout)
