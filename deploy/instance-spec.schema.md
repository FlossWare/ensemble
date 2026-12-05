# Instance Spec Schema (ADR-0038, issue #97)

The instance spec is the ONLY hand-authored construction artifact. The
factory interpreter consumes it; every derived file (gw.env, unit
environments) is generated from it. Default = all-internal = today's
ensemble-01 wiring exactly.

## Top-level fields

| Field | Type | Values | Notes |
|---|---|---|---|
| `name` | str | e.g. `ensemble-01` | instance identity |
| `substrate` | enum | `vm-with-containers` \| `containers-on-host` \| `systemd-vm` \| `chroot` | isolation requirement picks it (ADR-0038 am.4) |
| `vm_host` | str | IP/hostname | the instance's address (used to derive self-referential URLs) |

## Contract bindings

Each contract is a mapping with EXACTLY these keys:

```yaml
<contract>:
  impl: <realization>        # REQUIRED — must be in the known set (fails loud)
  placement: internal|external
  params: {...}              # per-impl tunables; provisioner defaults fill gaps
  ref: <url-or-desc>         # REQUIRED when placement=external; forbidden when internal
```

### Known contracts and realizations (validation fails loud on unknown)

| Contract | Realizations | Provisioner |
|---|---|---|
| `queue` | `redis`, `postgres` | provision-redis.sh (maxmemory 14G, noeviction — the 2026-12-02 lessons as DEFAULTS) |
| `persistence` | `postgres` | provision-postgres.sh (trust auth inside firewall) |
| `vectors` | `qdrant`, `pgvector` | provision-qdrant.sh |
| `graph` | `neo4j` | provision-neo4j.sh (auth=none, 1g heap/pagecache) |
| `lexical` | `opensearch` | provision-opensearch.sh (2g heap, security off) |
| `coverage` | `lmdb`, `postgres` | engine-side (no instance member; placement always describes where the LEDGER lives) |
| `models` | `gateway-routes` | spec-only: route table under `params.routes`, each `{name, url, type, internal_only}` |
| `feed` | `gateway-method` | spec-only (#96): the gateway's ingest/next|submit|depth surface |

### Param defaults (provisioner-inherited unless overridden)

- redis: `maxmemory: 14gb`, `policy: noeviction`, `port: 6379`, `volume: redisdata`
- postgres: `port: 5432`, `volume: pgdata`, `auth: trust`
- qdrant: `ports: [6333, 6334]`, `volume: qdrantdata`
- neo4j: `ports: [7474, 7687]`, `volume: neo4jdata`, `heap: 1g`, `pagecache: 1g`
- opensearch: `port: 9200`, `volume: osdata`, `java_opts: "-Xms2g -Xmx2g"`

## Derived artifacts (generated, never hand-edited)

- `gw.env`: ENSEMBLE_VM_HOST, ENSEMBLE_QUEUE_URL (from the queue binding),
  ENSEMBLE_EMBED_URL (from the first embed-type model route), flags
- systemd unit environments likewise

## Validation rules (all fail loud)

1. Unknown contract key → error naming the known set
2. Unknown impl for a known contract → error naming the contract's realizations
3. `placement: external` without `ref` → error
4. `placement: internal` with `ref` → error (internal members are constructed, not referenced)
5. `substrate` not in the enum → error
6. `models.routes` entries must have name+url+type; `internal_only: true` routes are REFUSED when the spec declares a public deployment (`public: true` at top level)
