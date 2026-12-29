"""NFSv3 procedure selection and hit verification for isolated D2 scenarios."""
import copy
import struct


def applicable(spec):
    keys = spec.get("keywords", {})
    return keys.get("fault_layer") == "storage-rpc" and keys.get("ch_deployment") == "single"


def operation(spec):
    return ("READDIRPLUS", 17) if spec["keywords"]["phase"].startswith("scan.") else ("READ", 6)


def injection(spec):
    step, = [s for s in spec["steps"] if s.get("hook") == "nfs-fault-rpc" and s["args"]["action"] == "inject"]
    return step


def validate(spec):
    name, procedure = operation(spec)
    args = injection(spec)["args"]
    modes = spec["keywords"]["fault_mode"]
    if modes == ["delay"] and (args.get("multiplier") != 2 or args.get("max_hits") != 1):
        raise ValueError("invalid NFS delay")
    if (modes not in (["reset","delay"], ["reset"], ["delay"])
            or args["operations"] != [name] or args["procedure"] != procedure
            or args["mode"] != ("delay" if modes == ["delay"] else "permanent")):
        raise ValueError("invalid NFS operation or mode")


def variant(spec, mode):
    validate(spec)
    if mode not in spec["keywords"]["fault_mode"]:
        raise ValueError("unplanned RPC variant")
    result = copy.deepcopy(spec)
    result["keywords"]["fault_mode"] = [mode]
    if mode == "delay" and spec["keywords"]["fault_mode"] != [mode]:
        # Keep baseline, D2 and the original attempt. Delay one request and
        # require that attempt to succeed without scheduling a healthy rerun.
        step = injection(result)
        step["args"].update(mode="delay", multiplier=2, max_hits=1)
        index = result["steps"].index(step)
        wait, clear = result["steps"][index+1:index+3]
        if (wait["kind"] != "expect-exit" or not wait["expect"].pop("nonzero", False)
                or clear.get("hook") != "nfs-fault-rpc" or clear["args"]["action"] != "clear"):
            raise ValueError("invalid RPC recovery sequence")
        wait["expect"]["zero"] = True
        del result["steps"][index+3:]
    return result


def matches(header, procedure):
    """Use just the six CALL header words, before any RPC credential or arguments."""
    return len(header) >= 24 and struct.unpack_from(">6I", header)[1:] == (0, 2, 100003, 3, procedure)


def verify_hits(spec, data, paths, fixture):
    name, procedure = operation(spec)
    mode, = spec["keywords"]["fault_mode"]
    hits = data.get("rpc_hits")
    if not isinstance(hits, list) or len(hits) != data["hits"] or (mode == "delay" and len(hits) != 1):
        raise ValueError("missing or extra NFS hit")
    observed = set()
    for hit in hits:
        header = hit.get("header", "")
        if (not isinstance(header, str) or len(header) != 48 or not matches(bytes.fromhex(header), procedure)
                or hit["effect"] != mode):
            raise ValueError("wrong NFS procedure or fault")
        if mode == "delay" and not (type(hit.get("base_us")) is int and hit["base_us"] > 0
                and type(hit.get("delayed_us")) is int and hit["delayed_us"] >= 2 * hit["base_us"]):
            raise ValueError("unobserved NFS delay")
        observed.add(hit["path"])
    if observed != set(paths) or not observed:
        raise ValueError("unmatched NFS fault paths")
    if fixture is not None:
        allowed = (set(fixture["after"]["dirs"]) if name == "READDIRPLUS" else
                   {c.get("to", c["path"]) for c in fixture["changes"] if c["operation"] != "delete"})
        if not observed <= allowed:
            raise ValueError("NFS fault outside D2 workload")
