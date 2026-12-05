#!/usr/bin/env python3
"""ensemble-construct.py — the factory interpreter (ADR-0038, issue #97).

Reads an instance spec, constructs ONLY the members marked internal
(dispatching to per-realization provisioners keyed by (contract, impl)
with the spec's params plumbed as the PREFIXED env names those
provisioners read), and GENERATES the derived env file (gw.env).

Safety (review F7/F9): non-dry-run construction refuses to run unless
the local hostname matches the spec's vm_host, refuses unimplemented
substrates, and provisioners refuse --replace on running containers
without --force. gw.env is written atomically at mode 0600, preserving
the existing ENSEMBLE_GATEWAY_TOKEN line exactly.

Usage:
  ensemble-construct.py <spec.yaml> [--dry-run] [--out-dir DIR] [--force]

--dry-run prints the construction plan WITHOUT executing anything.
--out-dir is REQUIRED for real construction (F8: no silent skip of
env generation). --force allows replacing running containers (F9).
"""
from __future__ import annotations

import base64
import os
import shlex
import socket
import subprocess
import sys
import tempfile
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
CONSTRUCTED = ensemble_spec.CONSTRUCTED
PROVISIONERS = ensemble_spec.PROVISIONERS
PARAM_ENV = ensemble_spec.PARAM_ENV
validate = ensemble_spec.validate
queue_url = ensemble_spec.queue_url

HERE = Path(__file__).parent


def construction_plan(spec: dict, force: bool = False) -> dict:
    """The plan: provisioner dispatches + generated env. Pure function."""
    plan: dict = {"name": spec.get("name", "?"),
                  "substrate": spec.get("substrate"),
                  "vm_host": spec.get("vm_host", ""),
                  "force": force,
                  "steps": [], "env": {}, "externals": []}
    for contract in CONSTRUCTED:
        binding = spec.get(contract, {})
        if binding.get("placement") == "external":
            plan["externals"].append(
                {"contract": contract, "ref": binding.get("ref")})
            continue
        impl = binding.get("impl")
        prov = HERE / PROVISIONERS[(contract, impl)]
        # F2: spec params -> the PREFIXED env names the provisioner reads
        env: dict[str, str] = {}
        for key, val in (binding.get("params") or {}).items():
            env_name = PARAM_ENV.get((contract, impl, key))
            if env_name:  # validate() already failed loud on unmapped
                env[env_name] = str(val)
        if force:
            env["ENSEMBLE_PROVISION_FORCE"] = "1"
        plan["steps"].append(
            {"contract": contract, "impl": impl,
             "provisioner": str(prov), "env": env})
    # spec-only contracts with external placement
    for contract in ("coverage", "models", "feed"):
        binding = spec.get(contract, {})
        if isinstance(binding, dict) \
                and binding.get("placement") == "external":
            plan["externals"].append(
                {"contract": contract, "ref": binding.get("ref")})
    # F6: derived env from placement + impl + port
    routes = []
    models = spec.get("models")
    if isinstance(models, dict):
        params = models.get("params")
        if isinstance(params, dict):
            routes = params.get("routes") or []
    embed = next((r["url"] for r in routes if r.get("type") == "embed"),
                 "http://192.168.1.21:8771")
    plan["env"] = {
        "ENSEMBLE_VM_HOST": plan["vm_host"],
        "ENSEMBLE_EMBED_URL": embed,
        "ENSEMBLE_QUEUE_URL": queue_url(spec),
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


def _atomic_write_0600(path: Path, content: str) -> None:
    """F8: write via temp file at mode 0600 then rename — no umask
    window on a file holding the gateway token."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".gw.env.")
    try:
        os.write(fd, content.encode())
        os.close(fd)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:
        os.close(fd) if not os.close(fd) else None
        raise


def _extract_token_line(path: Path) -> str | None:
    """F8: preserve the EXACT ENSEMBLE_GATEWAY_TOKEN line (exact key
    match, not a substring that could match comments)."""
    if not path.exists():
        return None
    for line in path.read_text().splitlines():
        if line.startswith("ENSEMBLE_GATEWAY_TOKEN="):
            return line
    return None


def _local_matches_vm_host(vm_host: str) -> bool:
    """F7: refuse to construct on the wrong machine."""
    try:
        local = socket.gethostbyname(socket.gethostname())
        return local == vm_host
    except OSError:
        return False


def main() -> None:
    argv = sys.argv[1:]
    if not argv or argv[0].startswith("--"):
        sys.exit(__doc__)
    spec_path = Path(argv[0])
    dry = "--dry-run" in argv
    force = "--force" in argv
    out_dir = None
    if "--out-dir" in argv:
        idx = argv.index("--out-dir")
        if idx + 1 < len(argv):
            out_dir = Path(argv[idx + 1])
    spec = yaml.safe_load(spec_path.read_text())
    errs = validate(spec)
    if errs:
        for e in errs:
            print(f"INVALID SPEC: {e}", file=sys.stderr)
        sys.exit(1)
    plan = construction_plan(spec, force)
    if dry:
        print(f"# construction plan for {plan['name']} "
              f"(substrate: {plan['substrate']}) — DRY RUN")
        for step in plan["steps"]:
            envs = " ".join(f"{k}={shlex.quote(v)}"
                            for k, v in sorted(step["env"].items()))
            print(f"STEP {step['contract']} ({step['impl']}): "
                  f"{step['provisioner']} {envs}".rstrip())
        print("STEP boot: sudo -n systemctl enable --now "
              "podman-restart.service (fail loud)")
        for ext in plan["externals"]:
            print(f"EXTERNAL {ext['contract']}: {ext['ref']} "
                  f"(not constructed)")
        print(f"GEN gw.env: {plan['env']} + TOKEN=<preserved-or-new>")
        return
    # F7: refuse to construct on the wrong machine
    if not _local_matches_vm_host(plan["vm_host"]):
        sys.exit(f"REFUSED: this machine is not the spec's vm_host "
                 f"({plan['vm_host']}); construction would build "
                 f"containers locally while gw.env claims the VM. "
                 f"Run on the target, or use --dry-run.")
    # F8: --out-dir is REQUIRED for real construction
    if out_dir is None:
        sys.exit("REFUSED: real construction requires --out-dir "
                 "(gw.env generation is not optional; F8)")
    out_dir.mkdir(parents=True, exist_ok=True)
    # dispatch provisioners with a CLEAN env (F2: only the spec's
    # params + PATH — ambient ENSEMBLE_* cannot leak in)
    for step in plan["steps"]:
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
        env.update(step["env"])
        print(f"constructing {step['contract']} "
              f"({step['impl']}) via {step['provisioner']}")
        r = subprocess.run(["bash", str(step["provisioner"])], env=env)
        if r.returncode != 0:
            sys.exit(f"provisioner for {step['contract']} failed "
                     f"(rc={r.returncode}); construction aborted")
    # gw.env: atomic 0600 write, token preserved exactly (F8)
    gw = out_dir / "gw.env"
    token_line = _extract_token_line(gw)
    token_is_new = token_line is None
    if token_is_new:
        tok = base64.b64encode(os.urandom(24)).decode()
        tok = tok.replace("/", "").replace("+", "").replace("=", "")
        token_line = f"ENSEMBLE_GATEWAY_TOKEN={tok}"
    # backup the previous file before replace (F8)
    if gw.exists():
        backup = gw.with_suffix(".env.bak")
        backup.write_bytes(gw.read_bytes())
        os.chmod(backup, 0o600)
    _atomic_write_0600(gw, render_gw_env(plan, token_line))
    print(f"generated {gw} (token "
          f"{'NEW' if token_is_new else 'preserved'}; "
          f"previous backed up)" if gw.exists() else "")
    # F10: sudo'd, fail loud, shown in the plan
    r = subprocess.run(
        ["sudo", "-n", "systemctl", "enable", "--now",
         "podman-restart.service"])
    if r.returncode != 0:
        sys.exit("FAIL: podman-restart.service could not be enabled "
                 "(sudo -n systemctl); containers will not survive "
                 "reboot — construction aborted at the boot step")
    print(f"CONSTRUCTION COMPLETE: {plan['name']} "
          f"({len(plan['steps'])} internal members, "
          f"{len(plan['externals'])} external bindings)")


if __name__ == "__main__":
    main()
