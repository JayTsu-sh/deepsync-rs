#!/usr/bin/env python3
"""中断现场校验:读取 $FI_EVIDENCE_DIR/measurements.json,验证强杀发生在传输中途。

args {total_bytes, final_name, budget_detect_s}:
  - 两个不同的子进程均由 SIGKILL 终止
  - 0 < trigger_size < total_bytes(触发文件未传完)
  - final_existed_at_kill[final_name] 为 false(最终文件未原子落盘)
exit 0 现场成立;1 不成立。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    total_bytes = int(spec["total_bytes"])
    final_name = spec["final_name"]
    measurements_path = Path(os.environ.get("FI_EVIDENCE_DIR", ".")) / "measurements.json"
    if not measurements_path.is_file():
        print(f"missing {measurements_path}", file=sys.stderr)
        return 1
    measurements = json.loads(measurements_path.read_text(encoding="utf-8"))
    problems = []
    pids = measurements.get("killed_pids", [])
    if (len(pids) != 2 or len(set(pids)) != 2 or not all(type(p) is int and p > 0 for p in pids)
            or measurements.get("exit_codes") != [-9, -9]):
        problems.append("未确认双方均被强杀")
    elapsed = measurements.get("detection_ms")
    if type(elapsed) not in (int, float) or not 0 <= elapsed <= spec["budget_detect_s"] * 1000:
        problems.append("发出信号到确认双方退出的时间缺失或超过预算")
    trigger_size = measurements.get("trigger_size")
    if not (isinstance(trigger_size, int) and 0 < trigger_size < total_bytes):
        problems.append(f"trigger_size={trigger_size} 不满足 0 < size < {total_bytes}")
    final_existed = measurements.get("final_existed_at_kill", {}).get(final_name)
    if final_existed is not False:
        problems.append(f"final_existed_at_kill[{final_name}]={final_existed},期望 false")
    if problems:
        print("partial-kill verification FAILED:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print(
        f"OK trigger={measurements.get('trigger_file')} size={trigger_size}/{total_bytes} "
        f"killed={measurements['killed_pids']} detection_ms={measurements.get('detection_ms')}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
