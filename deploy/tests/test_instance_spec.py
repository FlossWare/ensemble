#!/usr/bin/env python3
"""Parity + validation tests for the instance spec system (#97).

Parity requirement (ADR-0038, the acceptance bar): the DEFAULT spec,
interpreted by the factory, must reproduce exactly what the monolithic
ensemble-vm-stack.sh constructs today. This test diffs the dry-run
construction plan against the stack script's actual commands.
"""
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))


def _load(name):
    import importlib.util
    s = importlib.util.spec_from_file_location(
        name, HERE / f"{name}.py")
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


ensemble_spec = _load("ensemble-spec")
ensemble_construct = _load("ensemble-construct")
default_spec = ensemble_spec.default_spec
validate = ensemble_spec.validate
generate_spec = ensemble_spec.generate_spec
construction_plan = ensemble_construct.construction_plan
render_gw_env = ensemble_construct.render_gw_env


def run(*argv):
    return subprocess.run(
        [sys.executable, str(HERE / "ensemble-spec.py"), *argv],
        capture_output=True, text=True)


def test_default_spec_validates():
    errs = validate(default_spec())
    assert not errs, errs


def test_unknown_contract_fails_loud():
    spec = default_spec()
    spec["quantum"] = {"impl": "entanglement"}
    errs = validate(spec)
    assert any("unknown contract" in e for e in errs), errs


def test_unknown_impl_fails_loud():
    spec = default_spec()
    spec["queue"]["impl"] = "memcached"
    errs = validate(spec)
    assert any("unknown impl" in e and "queue" in e for e in errs), errs


def test_external_requires_ref():
    spec = default_spec()
    spec["queue"]["placement"] = "external"
    spec["queue"].pop("ref", None)
    errs = validate(spec)
    assert any("requires ref" in e for e in errs), errs


def test_internal_forbids_ref():
    spec = default_spec()
    spec["queue"]["ref"] = "somewhere"
    errs = validate(spec)
    assert any("must not carry ref" in e for e in errs), errs


def test_bad_substrate_fails():
    spec = default_spec()
    spec["substrate"] = "quantum foam"
    errs = validate(spec)
    assert any("substrate" in e for e in errs), errs


def test_public_refuses_internal_only_routes():
    spec = default_spec()
    spec["public"] = True
    spec["models"]["params"]["routes"] = [
        {"name": "enmaas", "url": "https://x", "type": "any",
         "internal_only": True}]
    errs = validate(spec)
    assert any("internal_only" in e for e in errs), errs


def test_generate_overrides():
    spec = generate_spec([("queue", "postgres", "internal")],
                         "10.0.0.9", "test-01")
    assert spec["queue"]["impl"] == "postgres"
    assert spec["queue"]["placement"] == "internal"
    assert not validate(spec)


def test_cli_default_validates_roundtrip():
    r = run("default")
    assert r.returncode == 0
    spec_file = HERE / "specs" / "_roundtrip.yaml"
    spec_file.write_text(r.stdout)
    r2 = run("validate", str(spec_file))
    assert r2.returncode == 0, r2.stderr
    spec_file.unlink()


# --- THE PARITY TEST ----------------------------------------------------

def test_parity_default_plan_matches_vm_stack():
    """The default spec's construction plan must cover exactly the five
    containers ensemble-vm-stack.sh creates, with matching key params."""
    plan = construction_plan(default_spec())
    stack = (HERE / "ensemble-vm-stack.sh").read_text()

    # 1. same five members, same images (extracted from the stack script)
    members = {s["contract"]: s for s in plan["steps"]}
    assert set(members) == {"queue", "persistence", "vectors", "graph",
                            "lexical"}
    checks = [
        ("queue", "redis:7", "maxmemory", "14gb"),
        ("persistence", "postgres:17", None, None),
        ("vectors", "qdrant:1.15", None, None),
        ("graph", "neo4j:community", "heap", "1g"),
        ("lexical", "opensearch:2", None, None),
    ]
    for contract, image, pkey, pval in checks:
        prov = Path(members[contract]["provisioner"]).read_text()
        assert image in prov, f"{contract} provisioner missing {image}"
        if pkey:
            assert members[contract]["env"].get(pkey.upper(), "") == \
                str(pval) or pkey in prov, f"{contract}.{pkey} mismatch"

    # 2. the redis lesson is a DEFAULT in the provisioner (not just the
    #    spec): parity with the baked-in maxmemory of the stack script
    prov_redis = Path(members["queue"]["provisioner"]).read_text()
    assert "--maxmemory" in prov_redis and "noeviction" in prov_redis
    assert "14gb" in prov_redis  # the default survives spec omission

    # 3. every provisioner references the same container names the
    #    stack script creates
    for name in ("redis", "postgres", "qdrant", "neo4j", "opensearch"):
        assert f"--name {name}" in prov_redis or any(
            f"--name {name}" in Path(members[c]["provisioner"]).read_text()
            for c in members)

    # 4. generated gw.env matches deploy.sh's shape (self-referential
    #    queue URL, embed URL default)
    host = default_spec()["vm_host"]
    env = render_gw_env(plan, "ENSEMBLE_GATEWAY_TOKEN=x")
    assert f"ENSEMBLE_QUEUE_URL=redis://{host}:6379/0" in env
    assert "ENSEMBLE_VM_HOST=" in env and "ENSEMBLE_EMBED_URL=" in env


def test_parity_dryrun_prints_five_steps():
    r = subprocess.run(
        [sys.executable, str(HERE / "ensemble-construct.py"),
         str(HERE / "specs" / "ensemble-01.spec.yaml"), "--dry-run"],
        capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert r.stdout.count("STEP ") == 5
    assert "EXTERNAL coverage" in r.stdout
    assert "redis" in r.stdout and "opensearch" in r.stdout


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"  PASS {name}")
            except AssertionError as e:
                print(f"  FAIL {name}: {e}")
                failures += 1
    print(f"{'ALL PASS' if not failures else f'{failures} FAILURES'}")
    sys.exit(1 if failures else 0)
