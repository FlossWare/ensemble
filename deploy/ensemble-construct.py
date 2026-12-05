#!/usr/bin/env python3
"""ensemble-construct.py — the factory interpreter (ADR-0038, issue #97).

Reads an instance spec, constructs ONLY the members marked internal
(dispatching to per-realization provisioners with the spec's params),
and GENERATES the derived env files (gw.env). Never touches external
bindings beyond recording their refs.

Usage:
  ensemble-construct.py <spec.yaml> [--dry-run] [--out-dir DIR]

--dry-run prints the construction plan (provisioner dispatch + env
generation) WITHOUT executing anything — the parity-test mode.
"""
from __future__ import annotations

import os
import shlex
import subprocess
import sys
from pathlib import Path

import yaml

def _load_spec_module():
    import importlib.util
    s = importlib.util.spec_from_file_location(
        "ensemble-spec", Path(__file__).parent / "ensemble-spec.py")
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


ensemble_spec = _load_spec_module()
CONTRACTS = ensemble_spec.CONTRACTS
validate = ensemble_spec.validate

HERE = Path(__file__).parent

# contracts that construct an instance member
CONSTRUCTED = ["queue", "persistence", "vectors", "graph", "lexical"]

# spec params -> provisioner env var prefix
ENV_PREFIX = {
    "queue": "ENSEMBLE_REDIS",        # redis realization
    "persistence": "ENSEMBLE_PG",
    "vectors": "ENSEMBLE_QDRANT",
    "graph": "ENSEMBLE_NEO4J",
    "lexical": "ENSEMBLE_OS",
}

PARAM_ENV = {
    ("queue", "maxmemory"): "MAXMEMORY",
    ("queue", "policy"): "POLICY",
    ("queue", "port"): "PORT",
    ("queue", "volume"): "VOLUME",
    ("persistence", "port"): "PORT",
    ("persistence", "volume"): "VOLUME",
    ("persistence", "auth"): "AUTH",
    ("vectors", "volume"): "VOLUME",
    ("vectors", "ports"): None,       # composite; skip (defaults hold)
    ("graph", "volume"): "VOLUME",
    ("graph", "heap"): "HEAP",
    ("graph", "pagecache"): "PAGECACHE",
    ("lexical", "volume"): "VOLUME",
    ("lexical", "port"): "PORT",
    ("lexical", "java_opts"): "JAVA_OPTS",
}


def construction_plan(spec: dict) -> dict:
    """The plan: provisioner dispatches + generated env. Pure function —
    the parity test diffs THIS against ensemble-vm-stack.sh's behavior."""
    plan: dict = {"name": spec.get("name", "?"),
                  "substrate": spec.get("substrate"),
                  "steps": [], "env": {}, "externals": []}
    host = spec.get("vm_host", "")
    for contract in CONSTRUCTED:
        binding = spec.get(contract, {})
        if binding.get("placement", "internal") == "external":
            plan["externals"].append(
                {"contract": contract, "ref": binding.get("ref")})
            continue
        meta = CONTRACTS[contract]
        prov = HERE / meta["provisioner"]
        env: dict[str, str] = {}
        for key, val in (binding.get("params") or {}).items():
            env_name = PARAM_ENV.get((contract, key))
            if env_name:
                v = val
                if isinstance(v, list):
                    v = v[0]  # composite ports: first element
                env[env_name] = str(v)
        plan["steps"].append(
            {"contract": contract, "impl": binding.get("impl"),
             "provisioner": str(prov), "env": env})
    # spec-only contracts (no instance member): report external bindings
    for contract, meta in CONTRACTS.items():
        if meta["provisioner"] is not None:
            continue  # handled above
        binding = spec.get(contract, {})
        if binding.get("placement") == "external":
            plan["externals"].append(
                {"contract": contract, "ref": binding.get("ref")})
    # derived env: gw.env from the bindings (generated, never hand-edited)
    routes = (spec.get("models", {}).get("params") or {}).get("routes") or []
    embed = next((r["url"] for r in routes if r.get("type") == "embed"),
                 "http://192.168.1.21:8771")
    plan["env"] = {
        "ENSEMBLE_VM_HOST": host,
        "ENSEMBLE_EMBED_URL": embed,
        "ENSEMBLE_QUEUE_URL": f"redis://{host}:6379/0",
    }
    return plan


def render_gw_env(plan: dict, token_line: str) -> str:
    """The generated gw.env content. The token line is passed separately
    (secrets are referenced, never embedded in specs)."""
    lines = [f"ENSEMBLE_VM_HOST={plan['env']['ENSEMBLE_VM_HOST']}",
             f"ENSEMBLE_EMBED_URL={plan['env']['ENSEMBLE_EMBED_URL']}",
             f"ENSEMBLE_QUEUE_URL={plan['env']['ENSEMBLE_QUEUE_URL']}",
             token_line]
    return "\n".join(lines) + "\n"


def main() -> None:
    argv = sys.argv[1:]
    if not argv:
        sys.exit(__doc__)
    spec_path = Path(argv[0])
    dry = "--dry-run" in argv
    out_dir = Path(argv[argv.index("--out-dir") + 1]) if \
        "--out-dir" in argv else None
    spec = yaml.safe_load(spec_path.read_text())
    errs = validate(spec)
    if errs:
        for e in errs:
            print(f"INVALID SPEC: {e}", file=sys.stderr)
        sys.exit(1)
    plan = construction_plan(spec)
    if dry:
        print(f"# construction plan for {plan['name']} "
              f"(substrate: {plan['substrate']}) — DRY RUN")
        for step in plan["steps"]:
            envs = " ".join(f"{k}={shlex.quote(v)}"
                            for k, v in step["env"].items())
            print(f"STEP {step['contract']} ({step['impl']}): "
                  f"{step['provisioner']} {envs}".rstrip())
        for ext in plan["externals"]:
            print(f"EXTERNAL {ext['contract']}: {ext['ref']} "
                  f"(not constructed)")
        print(f"GEN gw.env: {plan['env']} + TOKEN=<from-secrets>")
        return
    # real construction: dispatch provisioners with param env
    for step in plan["steps"]:
        env = dict(os.environ)
        env.update(step["env"])
        print(f"constructing {step['contract']} "
              f"({step['impl']}) via {step['provisioner']}")
        r = subprocess.run(["bash", str(step["provisioner"])], env=env)
        if r.returncode != 0:
            sys.exit(f"provisioner for {step['contract']} failed "
                     f"(rc={r.returncode}); construction aborted")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        # token: generated if absent (same policy as deploy.sh)
        token_file = out_dir / "gw.env"
        if token_file.exists():
            token_line = [l for l in token_file.read_text().splitlines()
                          if "TOKEN" in l][0]
        else:
            import base64
            tok = base64.b64encode(
                os.urandom(24)).decode().replace("/", "").replace(
                "+", "").replace("=", "")
            token_line = f"ENSEMBLE_GATEWAY_TOKEN={tok}"
        token_file.write_text(render_gw_env(plan, token_line))
        os.chmod(token_file, 0o600)
        print(f"generated {token_file} (spec-derived; "
              f"token {'kept' if 'kept' else 'new'})")
    subprocess.run(["bash", "-c",
                    "systemctl enable --now podman-restart.service "
                    "2>/dev/null || true"])
    print(f"CONSTRUCTION COMPLETE: {plan['name']} "
          f"({len(plan['steps'])} internal members, "
          f"{len(plan['externals'])} external bindings)")


if __name__ == "__main__":
    main()
