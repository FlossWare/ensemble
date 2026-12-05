#!/usr/bin/env python3
"""ensemble-spec.py — generate, validate, and diff ensemble instance specs.

ADR-0038 (#97): the instance spec is the only hand-authored construction
artifact. This tool authors/validates it and detects drift against a
running instance.

Usage:
  ensemble-spec.py default [--name N] [--vm-host H]   # all-internal spec (today's wiring)
  ensemble-spec.py validate <spec.yaml>
  ensemble-spec.py generate --binding c=impl[:placement] ...
  ensemble-spec.py diff <spec.yaml> <vm-host>          # drift vs a live instance
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import yaml

HERE = Path(__file__).parent

# --- the known universe (validation fails loud on anything else) --------
# Provisioners are keyed by (contract, impl) — F1: the HOW travels with
# the REALIZATION, not the contract. An impl with no provisioner can
# only be bound external (or is spec-only).

PROVISIONERS: dict[tuple[str, str], str] = {
    ("queue", "redis"): "provisioners/provision-redis.sh",
    ("persistence", "postgres"): "provisioners/provision-postgres.sh",
    ("vectors", "qdrant"): "provisioners/provision-qdrant.sh",
    ("graph", "neo4j"): "provisioners/provision-neo4j.sh",
    ("lexical", "opensearch"): "provisioners/provision-opensearch.sh",
}

CONTRACTS: dict[str, dict] = {
    "queue": {"impls": ["redis", "postgres"]},
    "persistence": {"impls": ["postgres"]},
    "vectors": {"impls": ["qdrant", "pgvector"]},
    "graph": {"impls": ["neo4j"]},
    "lexical": {"impls": ["opensearch", "tantivy"]},
    "coverage": {"impls": ["lmdb", "postgres"]},
    "models": {"impls": ["gateway-routes"]},
    "feed": {"impls": ["gateway-method"]},
    # engine services (spec-only contracts: no provisioner needed —
    # they deploy as systemd units, not containers)
    "learning": {"impls": ["ensemble-learning"]},
    "memory": {"impls": ["ensemble-memory"]},
    "compression": {"impls": ["ensemble-compression"]},
    "workers": {"impls": ["ensemble-workers"]},
}

# contracts that construct an instance member (have at least one
# provisioner realization)
CONSTRUCTED = sorted({c for c, _ in PROVISIONERS})

SUBSTRATES = ["vm-with-containers", "containers-on-host", "systemd-vm",
              "chroot"]
# F7: only this substrate is implemented; others fail loud
IMPLEMENTED_SUBSTRATES = ["vm-with-containers"]

# spec params -> provisioner env var, keyed by (contract, impl, param)
# F2: these are the PREFIXED names the provisioners actually read
PARAM_ENV: dict[tuple[str, str, str], str] = {
    ("queue", "redis", "maxmemory"): "ENSEMBLE_REDIS_MAXMEMORY",
    ("queue", "redis", "policy"): "ENSEMBLE_REDIS_POLICY",
    ("queue", "redis", "port"): "ENSEMBLE_REDIS_PORT",
    ("queue", "redis", "volume"): "ENSEMBLE_REDIS_VOLUME",
    ("queue", "redis", "image"): "ENSEMBLE_REDIS_IMAGE",
    ("persistence", "postgres", "port"): "ENSEMBLE_PG_PORT",
    ("persistence", "postgres", "volume"): "ENSEMBLE_PG_VOLUME",
    ("persistence", "postgres", "auth"): "ENSEMBLE_PG_AUTH",
    ("persistence", "postgres", "image"): "ENSEMBLE_PG_IMAGE",
    ("vectors", "qdrant", "http_port"): "ENSEMBLE_QDRANT_HTTP_PORT",
    ("vectors", "qdrant", "grpc_port"): "ENSEMBLE_QDRANT_GRPC_PORT",
    ("vectors", "qdrant", "volume"): "ENSEMBLE_QDRANT_VOLUME",
    ("vectors", "qdrant", "image"): "ENSEMBLE_QDRANT_IMAGE",
    ("graph", "neo4j", "volume"): "ENSEMBLE_NEO4J_VOLUME",
    ("graph", "neo4j", "heap"): "ENSEMBLE_NEO4J_HEAP",
    ("graph", "neo4j", "pagecache"): "ENSEMBLE_NEO4J_PAGECACHE",
    ("graph", "neo4j", "image"): "ENSEMBLE_NEO4J_IMAGE",
    ("lexical", "opensearch", "port"): "ENSEMBLE_OS_PORT",
    ("lexical", "opensearch", "volume"): "ENSEMBLE_OS_VOLUME",
    ("lexical", "opensearch", "java_opts"): "ENSEMBLE_OS_JAVA_OPTS",
    ("lexical", "opensearch", "image"): "ENSEMBLE_OS_IMAGE",
}

DEFAULT_PARAMS: dict[tuple[str, str], dict] = {
    ("queue", "redis"): {
        "maxmemory": "14gb", "policy": "noeviction", "port": 6379,
        "volume": "redisdata"},
    ("persistence", "postgres"): {
        "port": 5432, "volume": "pgdata", "auth": "trust"},
    ("vectors", "qdrant"): {
        "http_port": 6333, "grpc_port": 6334, "volume": "qdrantdata"},
    ("graph", "neo4j"): {
        "volume": "neo4jdata", "heap": "1g", "pagecache": "1g"},
    ("lexical", "opensearch"): {
        "port": 9200, "volume": "osdata",
        "java_opts": "-Xms2g -Xmx2g"},
}

ALLOWED_BINDING_KEYS = {"impl", "placement", "params", "ref"}


# --- validation ---------------------------------------------------------

def validate(spec: dict) -> list[str]:
    """Return a list of errors (empty = valid). Fails loud, never throws
    (F3: guarded against non-dict spec values)."""
    errs: list[str] = []
    if not isinstance(spec, dict):
        return ["spec is not a mapping"]
    name = spec.get("name", "?")
    sub = spec.get("substrate")
    if sub not in SUBSTRATES:
        errs.append(f"[{name}] substrate {sub!r} not in {SUBSTRATES}")
    elif sub not in IMPLEMENTED_SUBSTRATES:
        errs.append(f"[{name}] substrate {sub!r} is valid but NOT yet "
                    f"implemented; implemented: {IMPLEMENTED_SUBSTRATES}")
    vm_host = spec.get("vm_host")
    if not vm_host:
        errs.append(f"[{name}] vm_host is required (F7: derived URLs "
                    f"need it; construction must match it)")
    elif not isinstance(vm_host, str) or any(
            c in vm_host for c in (" ", "\n", "\r", "\t")):
        errs.append(f"[{name}] vm_host must be a single-line string "
                    f"with no whitespace (C6: env-line injection)")
    if "public" in spec and not isinstance(spec["public"], bool):
        errs.append(f"[{name}] public must be a boolean")
    if isinstance(vm_host, str) and vm_host.strip().startswith("127."):
        errs.append(f"[{name}] vm_host must not be loopback — "
                    f"127.0.0.0/8 matches every box (B5: instance "
                    f"identity, not a local-only convenience)")
    for key in spec:
        if key in ("name", "substrate", "vm_host", "public"):
            continue
        if key not in CONTRACTS:
            errs.append(f"[{name}] unknown contract {key!r}; "
                        f"known: {sorted(CONTRACTS)}")
    # F4: every constructible contract must be present (hand-authored
    # specs cannot silently omit a member that then gets default-built)
    for contract in CONSTRUCTED:
        if contract not in spec:
            errs.append(f"[{name}] constructible contract {contract!r} "
                        f"is missing; every member must be declared "
                        f"(internal or external)")
    for contract, binding in spec.items():
        if contract not in CONTRACTS:
            continue
        if not isinstance(binding, dict):
            errs.append(f"[{name}.{contract}] binding is not a mapping")
            continue
        # F4: reject unknown keys inside a binding (catches typos like
        # 'placment')
        unknown_keys = set(binding) - ALLOWED_BINDING_KEYS
        if unknown_keys:
            errs.append(f"[{name}.{contract}] unknown binding keys "
                        f"{sorted(unknown_keys)}; allowed: "
                        f"{sorted(ALLOWED_BINDING_KEYS)}")
        impl = binding.get("impl")
        known = CONTRACTS[contract]["impls"]
        if impl not in known:
            errs.append(f"[{name}.{contract}] unknown impl {impl!r}; "
                        f"realizations: {known}")
            continue
        placement = binding.get("placement")
        if placement not in ("internal", "external"):
            errs.append(f"[{name}.{contract}] placement {placement!r} "
                        f"must be internal|external (missing = error; "
                        f"be explicit)")
            continue
        ref = binding.get("ref")
        if placement == "external":
            if not ref:
                errs.append(f"[{name}.{contract}] external placement "
                            f"requires ref")
            elif not isinstance(ref, str) or any(
                    c in ref for c in ("\n", "\r")):
                errs.append(f"[{name}.{contract}] ref must be a "
                            f"single-line string (C6)")
            elif ref.strip().upper().startswith("TODO"):
                errs.append(f"[{name}.{contract}] ref is a TODO "
                            f"placeholder; set a real reference")
        else:
            if ref:
                errs.append(f"[{name}.{contract}] internal placement "
                            f"must not carry ref (members are "
                            f"constructed, not referenced)")
            # F1: an internal CONSTRUCTIBLE binding must have a
            # provisioner for its impl — postgres-queue/pgvector are
            # external-only until their provisioners exist. Spec-only
            # contracts (models/feed/coverage) have no instance member
            # and are exempt (review noise table: "do not block on
            # models/feed").
            if contract in CONSTRUCTED \
                    and (contract, impl) not in PROVISIONERS:
                errs.append(
                    f"[{name}.{contract}] impl {impl!r} has no "
                    f"provisioner and cannot be constructed internally; "
                    f"bind it external or implement its provisioner")
        params = binding.get("params")
        if params is not None:
            if not isinstance(params, dict):
                errs.append(f"[{name}.{contract}] params must be a "
                            f"mapping")
            elif placement == "internal" and contract in CONSTRUCTED:
                # F5: params of a constructed member must all be
                # mappable for THIS impl — an impl switch that kept the
                # old realization's params fails loud here
                for pkey in params:
                    if (contract, impl, pkey) not in PARAM_ENV:
                        allowed = sorted(
                            k[2] for k in PARAM_ENV
                            if k[0] == contract and k[1] == impl)
                        errs.append(
                            f"[{name}.{contract}] param {pkey!r} has no "
                            f"env mapping for impl {impl!r}; allowed: "
                            f"{allowed}")
    # models route-table shape (F3: guarded — a string/null models
    # binding is an error, not a crash)
    models = spec.get("models")
    if models is not None:
        if not isinstance(models, dict):
            errs.append(f"[{name}.models] binding must be a mapping")
        else:
            params = models.get("params")
            routes = params.get("routes") if isinstance(params,
                                                        dict) else None
            if routes is not None:
                if not isinstance(routes, list):
                    errs.append(f"[{name}.models] params.routes must be "
                                f"a list")
                else:
                    for i, r in enumerate(routes):
                        if not isinstance(r, dict) or not (
                                r.get("name") and r.get("url")
                                and r.get("type")):
                            errs.append(f"[{name}.models] route[{i}] "
                                        f"needs name+url+type")
                        elif not isinstance(r.get("url"), str) or any(
                                c in r["url"]
                                for c in (" ", "\n", "\r")):
                            errs.append(f"[{name}.models] route[{i}] "
                                        f"url must be single-line (C6)")
                        elif spec.get("public") and r.get("internal_only"):
                            errs.append(
                                f"[{name}.models] route "
                                f"{r.get('name')!r} is internal_only "
                                f"but the spec declares public")
    return errs


# --- spec builders ------------------------------------------------------

def default_spec(name: str = "ensemble-01",
                 vm_host: str = "") -> dict:
    """All-internal spec reproducing today's ensemble-01 construction
    exactly (the parity baseline). C9: every CONSTRUCTED contract must
    have a DEFAULT_PARAMS row — asserted at import, no StopIteration
    at authoring time."""
    spec: dict = {
        "name": name,
        "substrate": "vm-with-containers",
        "vm_host": vm_host,
    }
    for contract in CONSTRUCTED:
        rows = [impl for (c, impl) in DEFAULT_PARAMS if c == contract]
        assert rows, (
            f"C9: no DEFAULT_PARAMS row for constructed contract "
            f"{contract!r} — the tables are out of sync")
        impl = rows[0]
        spec[contract] = {
            "impl": impl,
            "placement": "internal",
            "params": dict(DEFAULT_PARAMS[(contract, impl)]),
        }
    spec["coverage"] = {"impl": "lmdb", "placement": "external",
                        "ref": "laptop-02 ledger"}
    spec["models"] = {
        "impl": "gateway-routes", "placement": "internal",
        "params": {"routes": [
            {"name": "embed-gpu", "type": "embed",
             "url": "http://192.168.1.21:8770",
             "adapter": "native"}]}}
    spec["feed"] = {"impl": "gateway-method", "placement": "internal"}
    return spec


def generate_spec(overrides: list[tuple[str, str, str]], vm_host: str,
                  name: str, refs: dict[str, str] | None = None) -> dict:
    """Flag-driven authoring over the default. F5: an impl switch
    REPLACES params with the new impl's defaults (never keeps the old
    realization's params). C3: an external binding REQUIRES --ref —
    no TODO placeholders (validate would reject them anyway)."""
    refs = refs or {}
    spec = default_spec(name, vm_host)
    for contract, impl, placement in overrides:
        if contract not in CONTRACTS:
            sys.exit(f"unknown contract {contract!r}; "
                     f"known: {sorted(CONTRACTS)}")
        if impl not in CONTRACTS[contract]["impls"]:
            sys.exit(f"unknown impl {impl!r} for {contract}; "
                     f"realizations: {CONTRACTS[contract]['impls']}")
        if placement == "external" and not refs.get(contract):
            sys.exit(f"external binding {contract}={impl} requires "
                     f"--ref {contract}=VALUE (C3: no TODO refs)")
        binding = spec[contract]
        old_impl = binding.get("impl")
        binding["impl"] = impl
        binding["placement"] = placement
        binding.pop("ref", None)
        # F5: impl switch replaces params wholesale — the new impl's
        # defaults if they exist, else empty (NEVER the old
        # realization's params)
        if old_impl != impl:
            binding["params"] = dict(
                DEFAULT_PARAMS.get((contract, impl), {}))
        if placement == "external":
            binding["ref"] = refs[contract]
    return spec


# --- drift detection ----------------------------------------------------

def _ssh(vm_host: str, cmd: str) -> str | None:
    """None = UNREACHABLE (distinct from empty output — C5: diff must
    not conflate 'cannot read' with 'nothing running')."""
    try:
        r = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", f"fedora@{vm_host}", cmd],
            capture_output=True, text=True, timeout=30)
        return r.stdout if r.returncode == 0 else None
    except (subprocess.TimeoutExpired, OSError):
        return None


def live_state(vm_host: str) -> dict:
    """Read a running instance's actual wiring (read-only). B3: a
    MISSING gw.env file is not unreachable — `test -f` probes rc-0 on
    absent files so both paths are tried; only an ssh failure sets
    _unreachable. B4: a failed podman probe sets _probe_failed (one
    note), never per-member 'not running' noise."""
    state: dict = {}
    for path in ("~/ensemble-rebuild/gw.env", "/tmp/gw.env"):
        # B3/F1: an ALWAYS-rc-0 three-way probe — the shell prints
        # __ABSENT__ when the file is missing, the file's content when
        # present, and exits 0 in both cases so _ssh never conflates
        # "file not there" with "ssh failed" (which returns None)
        env_raw = _ssh(
            vm_host,
            f"if test -f {path}; then cat {path}; "
            f"else echo __ABSENT__; fi")
        if env_raw is None:
            state["_unreachable"] = True
            return state
        if env_raw.strip() == "__ABSENT__":
            continue  # reachable, file missing — try the next path
        if env_raw:
            for line in env_raw.splitlines():
                if "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    if "TOKEN" not in k:
                        state.setdefault(k, v)
            break  # first existing path wins
    ps = _ssh(vm_host, "sudo -n podman ps --format '{{.Names}}'")
    if ps is None:
        state["_probe_failed"] = True
        state["_containers"] = []
    else:
        state["_containers"] = sorted(ps.split())
    return state


def queue_url(spec: dict) -> str:
    """F6: derive the queue URL from placement + impl + port. External
    queues use their ref; internal redis uses vm_host:port. C7: params
    guarded against non-dict values."""
    q = spec.get("queue", {})
    if not isinstance(q, dict):
        return ""
    if q.get("placement") == "external":
        ref = str(q.get("ref", ""))
        # B2: the gateway's Redis.from_url needs a scheme; a bare
        # "host:port" ref would construct successfully and break the
        # gateway at startup. Normalize redis refs; reject others.
        if ref and "://" not in ref and q.get("impl") == "redis":
            return f"redis://{ref}/0"
        return ref
    params = q.get("params")
    port = params.get("port", 6379) if isinstance(params, dict) else 6379
    return f"redis://{spec.get('vm_host', '')}:{port}/0"


def diff(spec: dict, vm_host: str) -> list[str]:
    """Compare a spec against a live instance. Returns drift notes.
    C5: an unreachable host is its own note, NOT per-member 'not
    running' noise. The queue URL is compared even when the live
    value is missing (missing = drift when the spec has one). The
    duplicate redis check is gone (the CONSTRUCTED loop covers it)."""
    live = live_state(vm_host)
    if live.get("_unreachable"):
        return [f"UNREACHABLE: {vm_host} did not answer ssh — cannot "
                f"diff (this is not drift)"]
    if live.get("_probe_failed"):
        return [f"PROBE FAILED: {vm_host} reachable but the podman "
                f"probe failed (sudo/permissions?) — cannot diff "
                f"(this is not drift)"]
    notes: list[str] = []
    want_q = queue_url(spec)
    got_q = live.get("ENSEMBLE_QUEUE_URL", "")
    if want_q and got_q != want_q:
        notes.append(f"queue: spec wants {want_q}, live has {got_q!r}")
    for c in CONSTRUCTED:
        binding = spec.get(c, {})
        if not isinstance(binding, dict):
            continue
        if binding.get("placement") == "internal":
            member = binding.get("impl")
            if member not in live.get("_containers", []):
                notes.append(f"{c}: spec says internal {member} but "
                             f"the container is not running")
    return notes


# --- CLI ----------------------------------------------------------------

def _opt(argv: list[str], flag: str, default: str) -> str:
    if flag in argv and argv.index(flag) + 1 < len(argv):
        return argv[argv.index(flag) + 1]
    return default


def main() -> None:
    argv = sys.argv[1:]
    if not argv:
        print(__doc__)
        return
    cmd = argv[0]
    if cmd == "default":
        import argparse
        p = argparse.ArgumentParser(prog="ensemble-spec.py default")
        p.add_argument("--name", default="ensemble-01")
        p.add_argument("--vm-host", required=True,
                       help="the instance's IP on its network")
        args = p.parse_args(argv[1:])
        print(yaml.safe_dump(default_spec(args.name, args.vm_host),
                              sort_keys=False), end="")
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
        import argparse
        p = argparse.ArgumentParser(prog="ensemble-spec.py generate")
        p.add_argument("--binding", action="append", default=[],
                       metavar="CONTRACT=IMPL[:PLACEMENT]")
        p.add_argument("--ref", action="append", default=[],
                       metavar="CONTRACT=VALUE",
                       help="required when a binding is external")
        p.add_argument("--vm-host", required=True,
                       help="the instance's IP on its network")
        p.add_argument("--name", default="ensemble-01")
        try:
            args = p.parse_args(argv[1:])
        except SystemExit:
            raise
        overrides = []
        for b in args.binding:
            try:
                c, rest = b.split("=", 1)
                if ":" in rest:
                    impl, placement = rest.split(":", 1)
                else:
                    impl, placement = rest, "internal"
                overrides.append((c, impl, placement))
            except ValueError:
                sys.exit(f"--binding contract=impl[:placement], got {b!r}")
        refs = {}
        for r in args.ref:
            try:
                c, v = r.split("=", 1)
                refs[c] = v
            except ValueError:
                sys.exit(f"--ref contract=VALUE, got {r!r}")
        spec = generate_spec(overrides, args.vm_host, args.name, refs)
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
    sys.exit(f"unknown command {cmd!r}; see usage in docstring")


if __name__ == "__main__":
    main()
