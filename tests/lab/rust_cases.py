"""Resolve ignored Rust scenarios by function name, independent of module layout."""

import subprocess


def resolve_cases(listing, cases):
    """Require every requested scenario to have exactly one ignored test."""
    names = [line.removesuffix(": test") for line in listing.splitlines() if line.endswith(": test")]
    if not cases or len(set(cases)) != len(cases):
        raise ValueError("provide distinct Rust test names")
    paths = []
    for case in cases:
        matches = [name for name in names if name.rsplit("::", 1)[-1] == case]
        if len(matches) != 1:
            raise ValueError(f"{case}: expected one ignored test, found {len(matches)} {matches}. "
                             "Check the test target and enabled features.")
        paths.append(matches[0])
    return paths


def binary_case(binary, case):
    listing = subprocess.check_output([str(binary), "--list", "--ignored"], text=True, timeout=10)
    return resolve_cases(listing, (case,))[0]


def run_cases(*cases, cwd, env, package="app", features=(), timeout=None, offline=True):
    """Use the same Cargo target and flags for discovery and execution."""
    command = ["cargo", "test", "--locked", "-p", package, "--lib"]
    if features:
        command.extend(["--features", ",".join(features)])
    if offline:
        command.append("--offline")
    command.extend(["--", "--ignored"])
    listing = subprocess.check_output([*command, "--list"], cwd=cwd, env=env, text=True, timeout=timeout)
    paths = resolve_cases(listing, cases)
    subprocess.run([*command, "--exact", "--nocapture", "--test-threads=1", *paths],
                   cwd=cwd, env=env, check=True, timeout=timeout)
