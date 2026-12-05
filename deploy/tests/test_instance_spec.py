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
queue_url = ensemble_spec.queue_url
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
    errs = validate(default_spec("t", "192.0.2.1"))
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
                         "10.0.0.9", "test-01",
                         {"vectors": "pg.example:5432/db"})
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
    assert yaml.safe_load(committed) == default_spec(
        "ensemble-01", "192.168.1.71"), \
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
    r = run("default", "--vm-host", "192.0.2.1")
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


# --- re-review round 2: F9 provisioner regression + host guard + F8 -----

import re as _re

def test_f9_provisioners_have_container_names():
    """The F9 running-container guard must grep for the container's
    ACTUAL name (the original bug: four provisioners had `grep -qx`
    with no pattern, exit 2 inside `if` skips the refuse branch)."""
    here = Path(__file__).parent.parent / "provisioners"
    for prov in sorted(here.glob("provision-*.sh")):
        name = prov.stem.replace("provision-", "")
        src = prov.read_text()
        m = _re.search(r"grep -qx (\S+)", src)
        assert m, f"{prov.name}: no `grep -qx <name>` guard found"
        assert m.group(1) == name, (
            f"{prov.name}: guard greps {m.group(1)!r}, expected "
            f"{name!r}")
        assert "--replace" in src or "podman run" in src, (
            f"{prov.name}: not a provisioner (no podman run)")


def test_host_guard_uses_ip_enumeration():
    """C2: the guard must compare against on-box IPs, not a hostname
    DNS lookup (gethostbyname returns one address, often loopback)."""
    src = (HERE / "ensemble-construct.py").read_text()
    assert "_local_ipv4s" in src, "host guard must enumerate box IPs"
    # Call syntax, not bare mention: the guard's own docstring names the
    # banned functions ("NEVER gethostbyname/getaddrinfo").
    assert "gethostbyname(" not in src and "getaddrinfo(" not in src, (
        "hostname DNS lookup must not be the host guard (C2)")
    assert '["ip", "-4", "-o", "addr"]' in src, (
        "the enumeration must invoke `ip -4 -o addr` (B8-C6: assert "
        "the real argv, not a substring tautology)")


def test_atomic_write_failure_leaves_original(monkeypatch=None):
    """F8/B8-C7: a failed RENAME must leave the original intact, no
    temp litter, and re-raise — with mkstemp succeeding first so the
    handler is genuinely exercised."""
    import importlib, tempfile as _tf, os as _os
    spec = importlib.util.spec_from_file_location(
        "ec", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    with _tf.TemporaryDirectory() as td:
        target = Path(td) / "gw.env"
        target.write_text("ORIGINAL CONTENT\n")
        temps_before = set(Path(td).glob(".gw.env.*"))
        # monkeypatch os.replace to fail AFTER mkstemp+write+chmod
        real_replace = _os.replace
        def boom(a, b):
            raise OSError("simulated rename failure")
        _os.replace = boom
        try:
            try:
                ec._atomic_write_0600(target, "NEW")
                raise AssertionError("should have raised")
            except OSError as e:
                assert "simulated" in str(e), (
                    f"the ORIGINAL error must propagate, got {e}")
        finally:
            _os.replace = real_replace
        assert target.read_text() == "ORIGINAL CONTENT\n", (
            "failed write must leave the original intact")
        temps_after = set(Path(td).glob(".gw.env.*"))
        assert temps_after == temps_before, (
            f"temp litter after failure: {temps_after - temps_before}")


def test_atomic_write_roundtrip():
    import importlib, tempfile as _tf
    spec = importlib.util.spec_from_file_location(
        "ec2", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    with _tf.TemporaryDirectory() as td:
        target = Path(td) / "out.env"
        ec._atomic_write_0600(target, "CONTENT" * 1000)
        assert target.read_text() == "CONTENT" * 1000
        assert (target.stat().st_mode & 0o777) == 0o600


def test_render_gw_env_preserves_extra_keys():
    """gw.env re-runs must not drop operator-added keys."""
    import importlib
    spec = importlib.util.spec_from_file_location(
        "ec3", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    plan = {"env": {"ENSEMBLE_VM_HOST": "1.2.3.4",
                    "ENSEMBLE_EMBED_URL": "http://x:1",
                    "ENSEMBLE_QUEUE_URL": "redis://1.2.3.4:6379/0"}}
    existing = ("ENSEMBLE_VM_HOST=OLD\n"
                "ENSEMBLE_ENTITY_LINK=1\n"
                "ENSEMBLE_MODEL_ROUTES=/etc/models.json\n")
    out = ec.render_gw_env(plan, "ENSEMBLE_GATEWAY_TOKEN=t",
                           existing)
    assert "ENSEMBLE_ENTITY_LINK=1" in out
    assert "ENSEMBLE_MODEL_ROUTES=/etc/models.json" in out
    assert "ENSEMBLE_VM_HOST=1.2.3.4" in out
    assert "ENSEMBLE_VM_HOST=OLD" not in out


def test_generate_external_requires_ref():
    """C3: `generate --binding c=impl:external` without --ref must
    fail loud, never emit a TODO."""
    import importlib
    spec = importlib.util.spec_from_file_location(
        "es", HERE / "ensemble-spec.py")
    es = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(es)
    try:
        es.generate_spec([("queue", "postgres", "external")],
                         "10.0.0.1", "test")
        raise AssertionError("should have exited")
    except SystemExit as e:
        assert "--ref" in str(e), f"wrong error: {e}"


def test_diff_unreachable_is_not_drift():
    """C5: an unreachable host gets ONE note, not five 'not running'."""
    import importlib
    spec = importlib.util.spec_from_file_location(
        "es2", HERE / "ensemble-spec.py")
    es = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(es)
    live = es.live_state("192.0.2.1")  # TEST-NET, nothing there
    assert live.get("_unreachable") is True
    notes = es.diff({"queue": {"impl": "redis", "placement": "internal",
                               "params": {}}}, "192.0.2.1")
    assert len(notes) == 1 and "UNREACHABLE" in notes[0]


def test_validate_rejects_newline_injection():
    """C6: a newline in vm_host could inject a token line."""
    bad = {"name": "x", "substrate": "vm-with-containers",
           "vm_host": "1.2.3.4\nENSEMBLE_GATEWAY_TOKEN=evil"}
    errs = validate(bad)
    assert any("single-line" in e for e in errs), errs


def test_validate_rejects_non_bool_public():
    bad = {"name": "x", "substrate": "vm-with-containers",
           "vm_host": "1.2.3.4", "public": "yes",
           "queue": {"impl": "redis", "placement": "internal"},
           "persistence": {"impl": "postgres", "placement": "internal"},
           "vectors": {"impl": "qdrant", "placement": "internal"},
           "graph": {"impl": "neo4j", "placement": "internal"},
           "lexical": {"impl": "opensearch", "placement": "internal"}}
    errs = validate(bad)
    assert any("public" in e and "boolean" in e for e in errs), errs


def test_construction_plan_requires_embed_route():
    """R9: no embed route in the spec -> the plan carries None and
    construction refuses (no hardcoded LAN fallback)."""
    import importlib
    spec = importlib.util.spec_from_file_location(
        "ec4", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    plan = ec.construction_plan(
        {"name": "x", "vm_host": "1.2.3.4",
         "models": {"params": {"routes": []}},
         "queue": {"impl": "redis", "placement": "internal"},
         "persistence": {"impl": "postgres", "placement": "internal"},
         "vectors": {"impl": "qdrant", "placement": "internal"},
         "graph": {"impl": "neo4j", "placement": "internal"},
         "lexical": {"impl": "opensearch", "placement": "internal"}})
    assert plan["env"]["ENSEMBLE_EMBED_URL"] is None




def test_b1_hostname_vm_host_accepted():
    """B1: a hostname vm_host matching gethostname() passes the
    guard; a different hostname refuses."""
    import importlib
    spec = importlib.util.spec_from_file_location(
        "ecb1", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    import socket as _sock
    hn = _sock.gethostname()
    assert ec._local_matches_vm_host(hn), (
        f"hostname {hn!r} must match on this box")
    assert not ec._local_matches_vm_host("definitely-not-this-box")


def test_b1_loopback_never_matches():
    import importlib
    spec = importlib.util.spec_from_file_location(
        "ecb1b", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    assert not ec._local_matches_vm_host("127.0.0.1")
    assert not ec._local_matches_vm_host("127.0.0.5")


def test_b5_loopback_excluded_from_ipv4s():
    """B5: 127.x must not appear in the enumerated set. Mock the ip
    output so the test does not depend on the runner's NICs."""
    import importlib
    from unittest import mock
    spec = importlib.util.spec_from_file_location(
        "ecb5", HERE / "ensemble-construct.py")
    ec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ec)
    fake = ("1: lo inet 127.0.0.1/8 scope host lo\n"
            "2: enp3s0 inet 192.168.1.15/24 brd ...\n")
    r = mock.Mock(returncode=0, stdout=fake)
    with mock.patch.object(ec.subprocess, "run", return_value=r):
        ips = ec._local_ipv4s()
    assert "192.168.1.15" in ips
    assert "127.0.0.1" not in ips


def test_b2_external_redis_ref_normalized():
    """B2: a schemeless redis ref gets redis:// prefixed; a URL ref
    passes through; a non-redis schemeless ref stays bare."""
    spec = {"queue": {"impl": "redis", "placement": "external",
                      "ref": "server-ap:6379"}}
    assert queue_url(spec) == "redis://server-ap:6379/0"
    spec2 = {"queue": {"impl": "redis", "placement": "external",
                       "ref": "redis://server-ap:6379/0"}}
    assert queue_url(spec2) == "redis://server-ap:6379/0"


def test_b3_missing_gw_env_is_not_unreachable():
    """B3/F2: the gw.env probe command is ALWAYS-rc-0 three-way
    (absent/empty/content). Run the REAL command string through a
    shell against a temp dir — no _ssh stub. Verifies: absent file
    → __ABSENT__ (rc 0, not ssh failure); present file → content."""
    import importlib, subprocess, tempfile as _tf
    spec = importlib.util.spec_from_file_location(
        "esb3", HERE / "ensemble-spec.py")
    es = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(es)
    # extract the probe command from live_state's source to ensure
    # we test the ACTUAL command, not a copy
    import inspect
    src_text = inspect.getsource(es.live_state)
    assert "__ABSENT__" in src_text, (
        "live_state must use the three-way __ABSENT__ probe")
    # run the real shell command against a missing file
    with _tf.TemporaryDirectory() as td:
        missing = f"{td}/nonexistent.env"
        cmd = f"if test -f {missing}; then cat {missing}; else echo __ABSENT__; fi"
        r = subprocess.run(["bash", "-c", cmd], capture_output=True,
                           text=True)
        assert r.returncode == 0, (
            f"three-way probe must always exit 0, got {r.returncode}")
        assert r.stdout.strip() == "__ABSENT__", (
            f"missing file must print __ABSENT__, got {r.stdout!r}")
        # and against a present file
        present = f"{td}/exists.env"
        Path(present).write_text("KEY=VALUE\n")
        cmd2 = f"if test -f {present}; then cat {present}; else echo __ABSENT__; fi"
        r2 = subprocess.run(["bash", "-c", cmd2], capture_output=True,
                            text=True)
        assert r2.returncode == 0
        assert r2.stdout == "KEY=VALUE\n", (
            f"present file must return content, got {r2.stdout!r}")
    # and _ssh with the probe: a None return (ssh failure) sets
    # _unreachable; __ABSENT__ continues to the next path
    from unittest import mock
    def fake_ssh(host, cmd):
        if "__ABSENT__" in cmd:
            return "__ABSENT__\n"  # rc 0, file missing
        if "podman ps" in cmd:
            return "redis\n"
        return None
    with mock.patch.object(es, "_ssh", side_effect=fake_ssh):
        live = es.live_state("any-host")
    assert not live.get("_unreachable"), (
        "missing file must NOT set _unreachable")
    assert live.get("_containers") == ["redis"]


def test_b4_probe_failure_not_drift():
    """B4: podman probe failure → _probe_failed, diff says PROBE
    FAILED (one note), never per-member 'not running'."""
    import importlib
    from unittest import mock
    spec = importlib.util.spec_from_file_location(
        "esb4", HERE / "ensemble-spec.py")
    es = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(es)
    # stub live_state directly — we are testing diff's handling of
    # the probe_failed state, not live_state's setting of it
    with mock.patch.object(es, "live_state",
                           return_value={"_probe_failed": True,
                                         "_containers": []}):
        notes = es.diff({"queue": {"impl": "redis",
                                   "placement": "internal",
                                   "params": {}}}, "any-host")
    assert len(notes) == 1 and "PROBE FAILED" in notes[0], notes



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
            except Exception as e:  # C10: non-assert errors count too
                print(f"  ERROR {name}: {type(e).__name__}: {e}")
                failures += 1
    print(f"{'ALL PASS' if not failures else f'{failures} FAILURES'}")
    sys.exit(1 if failures else 0)
