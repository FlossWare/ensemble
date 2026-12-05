#!/usr/bin/env python3
"""ensemble-spec.py — generate, validate, and diff ensemble instance specs.

ADR-0038 (#97): the instance spec is the only hand-authored construction
artifact. This tool authors/validates it and detects drift against a
running instance.

Usage:
  ensemble-spec.py default [--name N] [--vm-host H]   # all-internal spec (today's wiring)
  ensemble-spec.py validate <spec.yaml>
  ensemble-spec.py generate --contract c --impl i ...  # flag-driven authoring
  ensemble-spec.py diff <spec.yaml> <vm-host>          # drift vs a live instance
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import yaml

HERE = Path(__file__).parent

# --- the known universe (validation fails loud on anything else) --------

CONTRACTS: dict[str, dict] = {
    "queue": {
        "impls": ["redis", "postgres"],
        "provisioner": "provisioners/provision-redis.sh",
    },
    "persistence": {
        "impls": ["postgres"],
        "provisioner": "provisioners/provision-postgres.sh",
    },
    "vectors": {
        "impls": ["qdrant", "pgvector"],
        "provisioner": "provisioners/provision-qdrant.sh",
    },
    "graph": {
        "impls": ["neo4j"],
        "provisioner": "provisioners/provision-neo4j.sh",
    },
    "lexical": {
        "impls": ["opensearch"],
        "provisioner": "provisioners/provision-opensearch.sh",
    },
    "coverage": {"impls": ["lmdb", "postgres"], "provisioner": None},
    "models": {"impls": ["gateway-routes"], "provisioner": None},
    "feed": {"impls": ["gateway-method"], "provisioner": None},
}

SUBSTRATES = ["vm-with-containers", "containers-on-host", "systemd-vm",
              "chroot"]

# provisioners that construct an instance member (None = spec-only
# contract with no instance member to construct)
CONSTRUCTED = [c for c, d in CONTRACTS.items() if d["provisioner"]]

DEFAULT_PARAMS = {
    "queue": {"impl": "redis", "params": {
        "maxmemory": "14gb", "policy": "noeviction", "port": 6379,
        "volume": "redisdata"}},
    "persistence": {"impl": "postgres", "params": {
        "port": 5432, "volume": "pgdata", "auth": "trust"}},
    "vectors": {"impl": "qdrant", "params": {
        "ports": [6333, 6334], "volume": "qdrantdata"}},
    "graph": {"impl": "neo4j", "params": {
        "ports": [7474, 7687], "volume": "neo4jdata",
        "heap": "1g", "pagecache": "1g"}},
    "lexical": {"impl": "opensearch", "params": {
        "port": 9200, "volume": "osdata",
        "java_opts": "-Xms2g -Xmx2g"}},
    "coverage": {"impl": "lmdb", "placement": "external",
                 "ref": "laptop-02 ledger"},
    "models": {"impl": "gateway-routes", "params": {"routes": []}},
    "feed": {"impl": "gateway-method"},
}


# --- validation ---------------------------------------------------------

def validate(spec: dict) -> list[str]:
    """Return a list of errors (empty = valid). Fails loud, never throws."""
    errs: list[str] = []
    if not isinstance(spec, dict):
        return ["spec is not a mapping"]
    name = spec.get("name", "?")
    sub = spec.get("substrate")
    if sub not in SUBSTRATES:
        errs.append(f"[{name}] substrate {sub!r} not in {SUBSTRATES}")
    for key in spec:
        if key in ("name", "substrate", "vm_host", "public"):
            continue
        if key not in CONTRACTS:
            errs.append(f"[{name}] unknown contract {key!r}; "
                        f"known: {sorted(CONTRACTS)}")
    for contract, binding in spec.items():
        if contract not in CONTRACTS:
            continue
        if not isinstance(binding, dict):
            errs.append(f"[{name}.{contract}] binding is not a mapping")
            continue
        impl = binding.get("impl")
        known = CONTRACTS[contract]["impls"]
        if impl not in known:
            errs.append(f"[{name}.{contract}] unknown impl {impl!r}; "
                        f"realizations: {known}")
            continue
        placement = binding.get("placement", "internal")
        if placement not in ("internal", "external"):
            errs.append(f"[{name}.{contract}] placement {placement!r} "
                        f"must be internal|external")
        ref = binding.get("ref")
        if placement == "external" and not ref:
            errs.append(f"[{name}.{contract}] external placement "
                        f"requires ref")
        if placement == "internal" and ref:
            errs.append(f"[{name}.{contract}] internal placement must "
                        f"not carry ref (members are constructed, "
                        f"not referenced)")
        params = binding.get("params")
        if params is not None and not isinstance(params, dict):
            errs.append(f"[{name}.{contract}] params must be a mapping")
    # models route-table shape
    routes = (spec.get("models", {}).get("params", {}) or {}).get("routes")
    if routes is not None:
        if not isinstance(routes, list):
            errs.append(f"[{name}.models] params.routes must be a list")
        else:
            for i, r in enumerate(routes):
                if not isinstance(r, dict) or not (
                        r.get("name") and r.get("url") and r.get("type")):
                    errs.append(f"[{name}.models] route[{i}] needs "
                                f"name+url+type")
                elif spec.get("public") and r.get("internal_only"):
                    errs.append(f"[{name}.models] route "
                                f"{r.get('name')!r} is internal_only "
                                f"but the spec declares public")
    return errs


# --- spec builders ------------------------------------------------------

def default_spec(name: str = "ensemble-01",
                 vm_host: str = "192.168.1.71") -> dict:
    """All-internal spec reproducing today's ensemble-01 construction
    exactly (the parity baseline)."""
    spec: dict = {
        "name": name,
        "substrate": "vm-with-containers",
        "vm_host": vm_host,
    }
    for contract, d in DEFAULT_PARAMS.items():
        binding = {"impl": d["impl"]}
        if "placement" in d:
            binding["placement"] = d["placement"]
        if "params" in d:
            binding["params"] = dict(d["params"])
        if "ref" in d:
            binding["ref"] = d["ref"]
        if "placement" not in binding:
            binding["placement"] = "internal"
        spec[contract] = binding
    return spec


def generate_spec(overrides: list[tuple[str, str, str]], vm_host: str,
                  name: str) -> dict:
    """Flag-driven authoring: --contract c --impl i [--placement p] triples
    layered over the default. overrides = [(contract, impl, placement)]."""
    spec = default_spec(name, vm_host)
    for contract, impl, placement in overrides:
        if contract not in CONTRACTS:
            sys.exit(f"unknown contract {contract!r}; "
                     f"known: {sorted(CONTRACTS)}")
        if impl not in CONTRACTS[contract]["impls"]:
            sys.exit(f"unknown impl {impl!r} for {contract}; "
                     f"realizations: {CONTRACTS[contract]['impls']}")
        binding = spec[contract]
        binding["impl"] = impl
        binding["placement"] = placement
        if placement == "internal":
            binding.pop("ref", None)
        elif "ref" not in binding:
            binding["ref"] = f"TODO: set ref for external {contract}"
    return spec


# --- drift detection ----------------------------------------------------

def _ssh(vm_host: str, cmd: str) -> str:
    r = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", f"fedora@{vm_host}", cmd],
        capture_output=True, text=True, timeout=30)
    return r.stdout if r.returncode == 0 else ""


def live_state(vm_host: str) -> dict:
    """Read a running instance's actual wiring (read-only)."""
    state: dict = {}
    env_raw = _ssh(vm_host, "cat ~/ensemble-rebuild/gw.env 2>/dev/null")
    for line in env_raw.splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            if "TOKEN" not in k:
                state[k] = v
    ps = _ssh(vm_host, "sudo -n podman ps --format '{{.Names}}' 2>/dev/null")
    state["_containers"] = sorted(ps.split())
    return state


def diff(spec: dict, vm_host: str) -> list[str]:
    """Compare a spec against a live instance. Returns drift notes."""
    live = live_state(vm_host)
    notes: list[str] = []
    host = spec.get("vm_host", "")
    # queue binding vs live ENSEMBLE_QUEUE_URL
    q = spec.get("queue", {})
    if q.get("placement") == "internal" and q.get("impl") == "redis":
        want = f"redis://{host}:6379/0"
        got = live.get("ENSEMBLE_QUEUE_URL", "")
        if got and got != want:
            notes.append(f"queue: spec wants {want}, live has {got}")
        if "redis" not in live.get("_containers", []):
            notes.append("queue: spec says internal redis but the "
                         "container is not running")
    for c in CONSTRUCTED:
        binding = spec.get(c, {})
        if binding.get("placement") == "internal":
            member = {"queue": "redis", "persistence": "postgres",
                      "vectors": "qdrant", "graph": "neo4j",
                      "lexical": "opensearch"}[c]
            if member not in live.get("_containers", []):
                notes.append(f"{c}: spec says internal {member} but the "
                             f"container is not running")
    for k in ("ENSEMBLE_ENTITY_LINK",):
        if k in live and live[k] == "1" and "entity_link" not in str(spec):
            notes.append(f"live flag {k}=1 is not represented in the spec")
    return notes


# --- CLI ----------------------------------------------------------------

def main() -> None:
    argv = sys.argv[1:]
    if not argv:
        print(__doc__)
        return
    cmd = argv[0]
    if cmd == "default":
        name = _opt(argv, "--name", "ensemble-01")
        host = _opt(argv, "--vm-host", "192.168.1.71")
        spec = default_spec(name, host)
        print(yaml.safe_dump(spec, sort_keys=False), end="")
        return
    if cmd == "validate":
        if len(argv) < 2:
            sys.exit("usage: ensemble-spec.py validate <spec.yaml>")
        spec = yaml.safe_load(Path(argv[1]).read_text())
        errs = validate(spec)
        if errs:
            for e in errs:
                print(f"INVALID: {e}", file=sys.stderr)
            sys.exit(1)
        print(f"OK: {spec.get('name', 'spec')} validates "
              f"({len(spec)} top-level keys)")
        return
    if cmd == "generate":
        overrides: list[tuple[str, str, str]] = []
        vm_host = _opt(argv, "--vm-host", "192.168.1.71")
        name = _opt(argv, "--name", "ensemble-01")
        i = 1
        while i < len(argv):
            if argv[i] == "--binding":
                # --binding contract=impl[:placement]
                try:
                    c, rest = argv[i + 1].split("=", 1)
                    if ":" in rest:
                        impl, placement = rest.split(":", 1)
                    else:
                        impl, placement = rest, "internal"
                    overrides.append((c, impl, placement))
                except (IndexError, ValueError):
                    sys.exit("--binding contract=impl[:placement]")
                i += 2
            else:
                i += 1
        spec = generate_spec(overrides, vm_host, name)
        errs = validate(spec)
        if errs:
            for e in errs:
                print(f"INVALID: {e}", file=sys.stderr)
            sys.exit(1)
        print(yaml.safe_dump(spec, sort_keys=False), end="")
        return
    if cmd == "diff":
        if len(argv) < 3:
            sys.exit("usage: ensemble-spec.py diff <spec.yaml> <vm-host>")
        spec = yaml.safe_load(Path(argv[1]).read_text())
        errs = validate(spec)
        if errs:
            for e in errs:
                print(f"spec invalid, aborting diff: {e}", file=sys.stderr)
            sys.exit(1)
        notes = diff(spec, argv[2])
        if notes:
            print(f"DRIFT detected ({len(notes)}):")
            for n in notes:
                print(f"  - {n}")
            sys.exit(2)
        print("NO DRIFT: live instance matches the spec")
        return
    sys.exit(f"unknown command {cmd!r}; see usage in --help/docstring")


def _opt(argv: list[str], flag: str, default: str) -> str:
    return argv[argv.index(flag) + 1] if flag in argv else default


if __name__ == "__main__":
    main()
