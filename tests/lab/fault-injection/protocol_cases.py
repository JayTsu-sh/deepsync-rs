"""Supplement existing Nightly suites by endpoint role, not every path permutation."""
from smb_cases import build_case, generate as smb_cases


def expand(plan):
    if plan["schema_version"] != 1 or plan["exclude_existing"] != "smb-lisa.json":
        raise ValueError("invalid protocol plan")
    codes = plan["profiles"]
    original = list(smb_cases())
    for phase in plan["phases"]:
        scan = phase.startswith("scan.")
        for fault in plan["faults"]:
            # The original suite owns the full node x role grid for every phase.
            # A new backend only needs a representative outage for each endpoint role.
            covered = [c["keywords"]["protocol_path"][0].split("->") for c in original
                       if c["scenario"]["phase"] == phase and c["scenario"]["fault"] == fault]
            sources = [p for p in codes if not any(p == a for a, b in covered)]
            targets = [p for p in codes if not any(p == b for a, b in covered)]
            if scan:
                if fault == "normal" and phase in plan["local_scan_reuse"]:
                    sources.remove("local")
                targets = ["local"] * len(sources)
            else:
                if len(sources) != len(targets):
                    raise ValueError("unbalanced migration endpoint gaps")
                # Pair each uncovered source with one uncovered destination.
                shift = plan["target_shift"][fault]
                targets = targets[shift:] + targets[:shift]
            for i, (source, target) in enumerate(zip(sources, targets)):
                name = codes[source] if scan else f"{codes[source]}_{codes[target]}"
                path = f"{source}->{target}".replace("cifs_fas2750", "smb-rs")
                scenario = dict(phase=phase, path=path, fault=fault, protocol_code=name)
                if fault == "node-power":
                    scenario.update(node=plan["nodes"][i % 3],
                                    role=plan["roles"][(i + plan["phases"].index(phase)) % 3])
                yield build_case(scenario)
