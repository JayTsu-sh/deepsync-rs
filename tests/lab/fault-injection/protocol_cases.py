"""Expand the compact single-process matrix without renumbering the original cases."""
from itertools import product

from smb_cases import build_case, generate as smb_cases


def expand(plan):
    if plan["schema_version"] != 1 or plan["exclude_existing"] != "smb-lisa.json":
        raise ValueError("invalid protocol plan")
    existing = {tuple(sorted(c["scenario"].items())) for c in smb_cases()}
    codes = plan["profiles"]
    for phase, source in product(plan["phases"], codes):
        scan = phase.startswith("scan.")
        for target in (["local"] if scan else codes):
            name = codes[source] if scan else f"{codes[source]}_{codes[target]}"
            path = f"{source}->{target}".replace("cifs_fas2750", "smb-rs")
            for fault in plan["faults"]:
                variants = (product(plan["nodes"], plan["roles"])
                            if fault == "node-power" else [(None, None)])
                for node, role in variants:
                    scenario = dict(phase=phase, path=path, fault=fault)
                    if node is not None:
                        scenario.update(node=node, role=role)
                    if tuple(sorted(scenario.items())) in existing:
                        continue
                    yield build_case(dict(scenario, protocol_code=name))
