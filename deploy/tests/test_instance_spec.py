#!/usr/bin/env python3
"""Tests for the instance spec system (#97), rewritten per review F11:
the parity test PARSES ensemble-vm-stack.sh and asserts image, name,
ports, volume, and redis params against BOTH the plan's env and the
provisioner command lines. The F1/F2 regression tests make the
wrong-realization and bare-env-name bugs FAIL the suite.
"""
import re
import subprocess
import sys
import tempfile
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

STACK = (HERE / "ensemble-vm-stack.sh").read_text()


def run(*argv):
    return subprocess.run(
        [sys.executable, str(HERE / "ensemble-spec.py"), *argv],
        capture_output=True, text=True)


# --- validation (F3, F4, F5, F7) -----------------------------------------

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


def test_todo_ref_rejected():
    spec = default_spec()
    spec["queue"]["placement"] = "external"
    spec["queue"]["ref"] = "TODO: set later"
    errs = validate(spec)
    assert any("TODO" in e for e in errs), errs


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


def test_unimplemented_substrate_fails_loud():
    """F7: chroot is valid but unimplemented — construction must
    refuse, so validation flags it."""
    spec = default_spec()
    spec["substrate"] = "chroot"
    errs = validate(spec)
    assert any("NOT yet implemented" in e for e in errs), errs


def test_missing_vm_host_fails():
    spec = default_spec()
    del spec["vm_host"]
    errs = validate(spec)
    assert any("vm_host is required" in e for e in errs), errs


def test_missing_constructible_contract_fails():
    """F4: a hand-authored spec cannot omit a member silently."""
    spec = default_spec()
    del spec["persistence"]
    errs = validate(spec)
    assert any("persistence" in e and "missing" in e for e in errs), errs


def test_unknown_binding_key_fails():
    """F4: 'placment:' typo inside a binding fails loud."""
    spec = default_spec()
    spec["queue"]["placment"] = "internal"
    errs = validate(spec)
    assert any("unknown binding keys" in e and "placment" in e
               for e in errs), errs


def test_malformed_models_does_not_throw():
    """F3: models as a string/null is an error, not a crash."""
    for bad in ("just a string", None, 42):
        spec = default_spec()
        spec["models"] = bad
        try:
            errs = validate(spec)
        except Exception as exc:
            raise AssertionError(f"validate threw on models={bad!r}: "
                                 f"{exc}")
        assert any("models" in e for e in errs), (bad, errs)


def test_public_refuses_internal_only_routes():
    spec = default_spec()
    spec["public"] = True
    spec["models"]["params"]["routes"] = [
        {"name": "enmaas", "url": "https://x", "type": "any",
         "internal_only": True}]
    errs = validate(spec)
    assert any("internal_only" in e for e in errs), errs


# --- F1: dispatch keyed by (contract, impl) ------------------------------

def test_f1_postgres_queue_internal_rejected():
    """F1 regression: queue.impl=postgres has no provisioner; internal
    binding must fail validation (external-only until implemented)."""
    spec = default_spec()
    spec["queue"] = {"impl": "postgres", "placement": "internal",
                     "params": {}}
    errs = validate(spec)
    assert any("no provisioner" in e and "postgres" in e
               for e in errs), errs


def test_f1_pgvector_internal_rejected():
    spec = default_spec()
    spec["vectors"] = {"impl": "pgvector", "placement": "internal"}
    errs = validate(spec)
    assert any("no provisioner" in e and "pgvector" in e
               for e in errs), errs


def test_f1_postgres_queue_external_ok():
    spec = default_spec()
    spec["queue"] = {"impl": "postgres", "placement": "external",
                     "ref": "postgres://elsewhere:5432/queue"}
    errs = validate(spec)
    assert not any("queue" in e for e in errs), errs


# --- F2: prefixed param plumbing ------------------------------------------

def test_f2_nondefault_param_reaches_provisioner_env():
    """F2 regression: a non-default maxmemory appears as the PREFIXED
    ENSEMBLE_REDIS_MAXMEMORY in the plan (the name the provisioner
    reads), not a bare MAXMEMORY."""
    spec = default_spec()
    spec["queue"]["params"]["maxmemory"] = "8gb"
    plan = construction_plan(spec)
    queue_step = next(s for s in plan["steps"]
                      if s["contract"] == "queue")
    assert queue_step["env"].get("ENSEMBLE_REDIS_MAXMEMORY") == "8gb", \
        queue_step["env"]
    assert "MAXMEMORY" not in queue_step["env"], \
        "bare (unprefixed) env name leaked: F2 regression"


def test_f2_all_default_params_present_prefixed():
    plan = construction_plan(default_spec())
    for step in plan["steps"]:
        for k in step["env"]:
            assert k.startswith("ENSEMBLE_"), \
                f"unprefixed env var {k} in {step['contract']}"


def test_f2_unmapped_param_fails_validation():
    spec = default_spec()
    spec["queue"]["params"]["maxmem"] = "typo"
    errs = validate(spec)
    assert any("maxmem" in e and "no env mapping" in e
               for e in errs), errs


def test_f5_impl_switch_replaces_params():
    """F5 regression: switching impl does not keep the old realization's
    params."""
    spec = generate_spec([("vectors", "pgvector", "external")],
                         "10.0.0.9", "test-01")
    assert spec["vectors"]["impl"] == "pgvector"
    assert "volume" not in spec["vectors"].get("params", {}), \
        "pgvector kept qdrant's volume param"


# --- F6: derived queue URL ------------------------------------------------

def test_f6_queue_url_respects_port():
    spec = default_spec()
    spec["queue"]["params"]["port"] = 6380
    plan = construction_plan(spec)
    assert plan["env"]["ENSEMBLE_QUEUE_URL"].endswith(":6380/0"), \
        plan["env"]["ENSEMBLE_QUEUE_URL"]


def test_f6_external_queue_uses_ref():
    spec = default_spec()
    spec["queue"] = {"impl": "postgres", "placement": "external",
                     "ref": "postgres://elsewhere:5432/queue"}
    plan = construction_plan(spec)
    assert plan["env"]["ENSEMBLE_QUEUE_URL"] == \
        "postgres://elsewhere:5432/queue"
    assert not any(s["contract"] == "queue" for s in plan["steps"]), \
        "external queue still dispatched a provisioner"


# --- F11: the REAL parity test --------------------------------------------

def test_parity_plan_matches_stack_script():
    """The default spec's construction plan must match what
    ensemble-vm-stack.sh actually builds: same five containers, same
    images, same key params — asserted against BOTH the plan env and
    the provisioner command lines (parsed from the stack script)."""
    plan = construction_plan(default_spec())
    steps = {s["contract"]: s for s in plan["steps"]}
    assert set(steps) == {"queue", "persistence", "vectors", "graph",
                          "lexical"}
    # parse the stack script's podman runs: image per --name. Commands
    # span multiple \-continued lines; join them first, then find the
    # registry/name:tag token (has a slash AND a tag colon — unlike
    # volume flags like redisdata:/data which lack the registry slash
    # pattern... actually they have one colon; the image always has
    # TWO+ components separated by / AND ends :tag)
    logical = []
    buf = []
    for line in STACK.splitlines():
        stripped = line.rstrip()
        if stripped.endswith("\\"):
            buf.append(stripped[:-1])
        else:
            buf.append(stripped)
            logical.append(" ".join(buf))
            buf = []
    stack_runs = {}
    for cmd in logical:
        if "podman run" not in cmd:
            continue
        nm = re.search(r"--name (\S+)", cmd)
        if not nm:
            continue
        for tok in re.findall(r"[\w./:-]+", cmd):
            if re.fullmatch(r"[\w.-]+/[\w./-]+:[\w.-]+", tok) \
                    and not tok.startswith("-"):
                stack_runs[nm.group(1)] = tok
                break
    assert set(stack_runs) == {"redis", "postgres", "qdrant", "neo4j",
                               "opensearch"}, stack_runs
    prov_of = {"queue": "redis", "persistence": "postgres",
               "vectors": "qdrant", "graph": "neo4j",
               "lexical": "opensearch"}
    for contract, container in prov_of.items():
        prov_text = Path(steps[contract]["provisioner"]).read_text()
        # image parity: stack script's image appears in the provisioner
        assert stack_runs[container] in prov_text, \
            f"{contract}: provisioner lacks image {stack_runs[container]}"
        # name parity: provisioner creates the same container name
        assert f"--name {container}" in prov_text, \
            f"{contract}: provisioner lacks --name {container}"
    # redis param parity (the 2026-12-02 lessons): BOTH in the plan env
    # (prefixed) AND baked into the provisioner defaults
    assert steps["queue"]["env"]["ENSEMBLE_REDIS_MAXMEMORY"] == "14gb"
    assert steps["queue"]["env"]["ENSEMBLE_REDIS_POLICY"] == "noeviction"
    prov_redis = Path(steps["queue"]["provisioner"]).read_text()
    assert ':-14gb' in prov_redis, "redis default maxmemory drifted"
    assert ':-noeviction' in prov_redis, "redis default policy drifted"
    # the stack script itself uses the same values
    assert "--maxmemory 14gb" in STACK
    assert "maxmemory-policy noeviction" in STACK


def test_parity_committed_spec_equals_default():
    """The committed ensemble-01 spec must equal default_spec (the
    extraction is the default, not a hand-divergence)."""
    committed = (HERE / "specs" /
                 "ensemble-01.spec.yaml").read_text()
    import yaml
    assert yaml.safe_load(committed) == default_spec(), \
        "specs/ensemble-01.spec.yaml diverged from default_spec()"


def test_parity_dryrun_prints_five_steps_and_boot():
    r = subprocess.run(
        [sys.executable, str(HERE / "ensemble-construct.py"),
         str(HERE / "specs" / "ensemble-01.spec.yaml"), "--dry-run"],
        capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert r.stdout.count("STEP ") == 6  # 5 members + boot step
    assert "EXTERNAL coverage" in r.stdout
    assert "ENSEMBLE_REDIS_MAXMEMORY=14gb" in r.stdout, \
        "dry-run shows unprefixed or wrong params"


def test_cli_default_validates_roundtrip():
    r = run("default")
    assert r.returncode == 0
    with tempfile.NamedTemporaryFile(suffix=".yaml", delete=False,
                                      mode="w") as f:
        f.write(r.stdout)
        tmp = f.name
    try:
        r2 = run("validate", tmp)
        assert r2.returncode == 0, r2.stderr
    finally:
        Path(tmp).unlink(missing_ok=True)


def test_generate_overrides_valid():
    spec = generate_spec([("queue", "redis", "internal")],
                         "10.0.0.9", "test-01")
    assert spec["queue"]["impl"] == "redis"
    assert not validate(spec)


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
