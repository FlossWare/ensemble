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
    # F6: derived env from placement + impl + port. R9 (re-review):
    # the embed URL comes ONLY from an embed-type route in the spec —
    # NO hardcoded LAN fallback (a public instance on another network
    # would silently get the wrong embedder).
    routes = []
    models = spec.get("models")
    if isinstance(models, dict):
        params = models.get("params")
        if isinstance(params, dict):
            routes = params.get("routes") or []
    embed = next(
        (r.get("url") for r in routes
         if isinstance(r, dict) and r.get("type") == "embed"), None)
    plan["env"] = {
        "ENSEMBLE_VM_HOST": plan["vm_host"],
        "ENSEMBLE_EMBED_URL": embed,
        "ENSEMBLE_QUEUE_URL": queue_url(spec),
    }
    return plan


MANAGED_KEYS = {"ENSEMBLE_VM_HOST", "ENSEMBLE_EMBED_URL",
                "ENSEMBLE_QUEUE_URL", "ENSEMBLE_GATEWAY_TOKEN"}


def render_gw_env(plan: dict, token_line: str,
                  existing: str | None = None) -> str:
    """The generated gw.env content. The token line is passed separately
    (secrets are referenced, never embedded in specs). EXTRA keys the
    operator added (entity flags, model routes env, ...) are PRESERVED
    on re-runs — a rewrite must not silently drop them."""
    lines = [f"ENSEMBLE_VM_HOST={plan['env']['ENSEMBLE_VM_HOST']}",
             f"ENSEMBLE_EMBED_URL={plan['env']['ENSEMBLE_EMBED_URL']}",
             f"ENSEMBLE_QUEUE_URL={plan['env']['ENSEMBLE_QUEUE_URL']}",
             token_line]
    if existing:
        for line in existing.splitlines():
            if "=" in line and not line.startswith("#") \
                    and line.split("=", 1)[0] not in MANAGED_KEYS:
                lines.append(line)
    return "\n".join(lines) + "\n"


def _atomic_write_0600(path: Path, content: str) -> None:
    """F8: write via temp file at mode 0600 then rename — no umask
    window on a file holding the gateway token. The write loops
    (a short os.write must never rename a truncated gw.env); the
    handler closes exactly once, unlinks the temp on failure, and
    re-raises the ORIGINAL error."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".gw.env.")
    closed = False
    try:
        data = content.encode()
        view = memoryview(data)
        while view:
            n = os.write(fd, view)
            view = view[n:]
        os.close(fd)
        closed = True
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:
        if not closed:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(tmp)
        except OSError:
            pass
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


def _local_ipv4s() -> set[str]:
    """Non-loopback IPv4 addresses on this box's interfaces (C2: on-box
    enumeration, not hostname DNS). B5: `ip -4 -o addr` output is
    "IFNUM: IFNAME inet ADDR/LEN ..." — the interface name is parts[1],
    the address is parts[3]. B8-C8: a failed/missing `ip` is a REFUSED
    construction (empty set + explicit error), never a silent pass."""
    ips: set[str] = set()
    try:
        r = subprocess.run(["ip", "-4", "-o", "addr"],
                           capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"REFUSED: cannot enumerate local IPs (`ip -4` failed: "
              f"{exc})", file=sys.stderr)
        return ips  # empty: the guard fails closed
    if r.returncode != 0:
        print(f"REFUSED: cannot enumerate local IPs (`ip -4` rc="
              f"{r.returncode})", file=sys.stderr)
        return ips
    for line in r.stdout.splitlines():
        parts = line.split()
        # "2: enp3s0 inet 192.168.1.15/24 ..."
        if len(parts) >= 4 and parts[1] != "lo":
            addr = parts[3].split("/", 1)[0]
            if not addr.startswith("127."):
                ips.add(addr)
    return ips


def _local_matches_vm_host(vm_host: str) -> bool:
    """F7/C2/B1: refuse to construct on the wrong machine. Host
    identity is (a) an exact socket.gethostname() match, or (b) a
    non-loopback on-box IPv4. NEVER a DNS resolver call
    resolution reopens C2); NEVER 127.0.0.0/8 (any box is localhost)."""
    if not isinstance(vm_host, str) or not vm_host.strip():
        return False
    v = vm_host.strip()
    if v.startswith("127."):
        return False  # B5: loopback is not instance identity
    if v == socket.gethostname():
        return True
    return v in _local_ipv4s()


def main() -> None:
    import argparse
    p = argparse.ArgumentParser(
        prog="ensemble-construct.py",
        description=__doc__.split("Usage:")[0])
    p.add_argument("spec", help="path to the instance spec YAML")
    p.add_argument("--dry-run", action="store_true",
                   help="print the plan without executing")
    p.add_argument("--force", action="store_true",
                   help="allow replacing running containers")
    p.add_argument("--out-dir", metavar="DIR",
                   help="REQUIRED for real construction (gw.env target)")
    args = p.parse_args()
    spec_path = Path(args.spec)
    dry = args.dry_run
    force = args.force
    out_dir = Path(args.out_dir) if args.out_dir else None
    spec = yaml.safe_load(spec_path.read_text())
    errs = validate(spec)
    if errs:
        for e in errs:
            print(f"INVALID SPEC: {e}", file=sys.stderr)
        sys.exit(1)
    plan = construction_plan(spec, force)
    # R9: an embed route is REQUIRED — construction without one would
    # write a None embed URL into gw.env
    if not plan["env"]["ENSEMBLE_EMBED_URL"]:
        sys.exit("REFUSED: the spec has no embed-type model route; "
                 "the embed URL must be declared (add a route with "
                 "type: embed to models.params.routes)")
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
            done = [s["contract"] for s in plan["steps"][:plan["steps"].index(step)]]
            sys.exit(
                f"provisioner for {step['contract']} failed "
                f"(rc={r.returncode}). PARTIAL STATE: members "
                f"{done or ['none']} are UP; gw.env is NOT yet "
                f"written (no new token). Recovery: fix the "
                f"provisioner and re-run (members not yet up are "
                f"fresh; already-up members need --force or manual "
                f"`sudo -n podman rm -f <name>`).")
    # gw.env: atomic 0600 write, token preserved exactly (F8)
    gw = out_dir / "gw.env"
    had_previous = gw.exists()
    existing_text = gw.read_text() if had_previous else None
    token_line = _extract_token_line(gw) if had_previous else None
    token_is_new = token_line is None
    # an EMPTY token line is as good as none — mint a fresh one
    if token_line is not None \
            and not token_line.split("=", 1)[1].strip():
        token_line = None
        token_is_new = True
    if token_is_new:
        tok = base64.b64encode(os.urandom(24)).decode()
        tok = tok.replace("/", "").replace("+", "").replace("=", "")
        token_line = f"ENSEMBLE_GATEWAY_TOKEN={tok}"
    # backup the previous file through the same atomic-0600 helper
    # (F8: no umask window, no partial backup) — re-runs only; a true
    # first run has nothing to back up
    if had_previous:
        backup = gw.with_suffix(".env.bak")
        _atomic_write_0600(backup, existing_text)
    _atomic_write_0600(gw, render_gw_env(plan, token_line,
                                          existing_text))
    print(f"generated {gw} (token "
          f"{'NEW' if token_is_new else 'preserved'}"
          + ("; previous backed up to "
             f"{gw.with_suffix('.env.bak')}" if had_previous else "")
          + ")")
    # F10: sudo'd, fail loud, shown in the plan. A failure HERE leaves
    # partial state: provisioned members + new gw.env in place — say
    # so explicitly (the review: "aborted" was a lie).
    r = subprocess.run(
        ["sudo", "-n", "systemctl", "enable", "--now",
         "podman-restart.service"])
    if r.returncode != 0:
        sys.exit(
            "FAIL: podman-restart.service could not be enabled "
            "(sudo -n systemctl). PARTIAL STATE: all provisioned "
            f"members are UP and {gw} is WRITTEN (the token is in "
            f"that file). Recovery: run `sudo -n systemctl enable "
            "--now podman-restart.service` manually — do NOT re-run "
            "construction with --force (that replaces live members).")
    print(f"CONSTRUCTION COMPLETE: {plan['name']} "
          f"({len(plan['steps'])} internal members, "
          f"{len(plan['externals'])} external bindings)")


if __name__ == "__main__":
    main()
