import sqlite3

from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from ensemble.api import create_app


def _client(tmp_path):
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'generation-api.db'}"
    config = Config("alembic.ini")
    config.set_main_option("sqlalchemy.url", database_url)
    command.upgrade(config, "head")
    return TestClient(create_app(database_url=database_url))


def test_generation_api_creates_build_and_reports_missing_capabilities(tmp_path):
    with _client(tmp_path) as client:
        created = client.post("/api/v1/index/generations", json={})
        assert created.status_code == 200
        generation_id = created.json()["generation"]["generation_id"]

        status = client.get("/api/v1/index/generations")
        assert status.status_code == 200
        build = status.json()["build"]
        assert build["generation_id"] == generation_id
        assert build["activation_ready"] is False
        assert "memory" in build["blocked_capabilities"]
        assert "memory" in build["missing_checkpoints"]
        assert "memory_reconciliation" in build["missing_checkpoints"]


def test_generation_api_runs_all_copy_and_reconciliation_passes_before_fence(tmp_path):
    with _client(tmp_path) as client:
        created = client.post(
            "/api/v1/index/generations",
            json={"generation_id": "generation-api-test"},
        )
        assert created.status_code == 200

        copied = client.post(
            "/api/v1/index/generations/generation-api-test/copy/index",
            json={"page_size": 10},
        )
        assert copied.status_code == 200
        assert copied.json()["status"] == "complete"
        assert copied.json()["page_count"] == 0

        for capability in ("documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-api-test/copy/{capability}",
                json={"page_size": 10},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "complete"

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-api-test/reconcile/{capability}",
                json={"page_size": 10},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "caught_up"

        fenced = client.post(
            "/api/v1/index/generations/generation-api-test/fence",
        )
        assert fenced.status_code == 200
        assert fenced.json()["generation_id"] == "generation-api-test"
        status = client.get("/api/v1/index/generations")
        assert status.json()["build"]["activation_ready"] is True
        blocked_vector_write = client.put(
            "/api/v1/vector/collections/fenced_test/records",
            json={
                "ids": ["blocked-vector"], "embeddings": [[1.0, 0.0]],
                "documents": ["must not write while fenced"],
                "metadatas": [{"source_id": "fenced-source"}],
                "model": "test-model", "dimensions": 2,
            },
        )
        assert blocked_vector_write.status_code == 409



def test_generation_cutover_routes_retrieval_and_subsequent_writes(tmp_path):
    with _client(tmp_path) as client:
        first = client.post("/api/v1/ingest/documents", json={
            "source_id": "generation-source-1",
            "revision": 1,
            "title": "Generation source",
            "content": "generation cutover preserves searchable content",
            "chunk_profile": "window-v1",
            "media_type": "text/plain",
            "metadata": {"origin": "test", "locator": "test://generation-source-1"},
        })
        assert first.status_code == 201

        created = client.post(
            "/api/v1/index/generations",
            json={"generation_id": "generation-cutover-test"},
        )
        assert created.status_code == 200

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-cutover-test/copy/{capability}",
                json={"page_size": 20},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "complete"

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-cutover-test/reconcile/{capability}",
                json={"page_size": 20},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "caught_up"

        fenced = client.post("/api/v1/index/generations/generation-cutover-test/fence")
        assert fenced.status_code == 200
        activated = client.post("/api/v1/index/generations/generation-cutover-test/activate")
        assert activated.status_code == 200
        assert activated.json()["active_generation_id"] == "generation-cutover-test"
        retried = client.post("/api/v1/index/generations/generation-cutover-test/activate")
        assert retried.status_code == 200
        assert retried.json()["already_active"] is True

        before = client.post("/api/v1/search/retrieve", json={
            "query": "searchable content", "limit": 10, "rerank": False,
        })
        assert before.status_code == 200
        assert any(hit["source_id"] == "generation-source-1" for hit in before.json()["results"])

        knowledge = client.post("/api/v1/knowledge/records", json={
            "source_id": "generation-knowledge-source",
            "revision_sequence": 1,
            "revision_id": "knowledge-revision-1",
            "title": "Generation Knowledge",
            "content": "knowledge content remains available after generation cutover",
            "provenance": {"origin": "test", "locator": "test://generation-knowledge-source"},
            "profiles": {"chunking": "window-v1", "media_type": "text/plain"},
        })
        assert knowledge.status_code == 200
        with sqlite3.connect(tmp_path / "generation-api.db") as connection:
            knowledge_row = connection.execute(
                "SELECT tombstoned FROM ensemble_knowledge_generation_records "
                "WHERE generation_id = ? AND source_id = ?",
                ("generation-cutover-test", "generation-knowledge-source"),
            ).fetchone()
        assert knowledge_row == (0,)

        second = client.post("/api/v1/ingest/documents", json={
            "source_id": "generation-source-2",
            "revision": 1,
            "title": "Post cutover source",
            "content": "new writes enter the active generation",
            "chunk_profile": "window-v1",
            "media_type": "text/plain",
            "metadata": {"origin": "test", "locator": "test://generation-source-2"},
        })
        assert second.status_code == 201

        after = client.post("/api/v1/search/retrieve", json={
            "query": "active generation", "limit": 10, "rerank": False,
        })
        assert after.status_code == 200
        assert any(hit["source_id"] == "generation-source-2" for hit in after.json()["results"])

        vector_write = client.put(
            "/api/v1/vector/collections/generation_test/records",
            json={
                "ids": ["generation-vector-1"],
                "embeddings": [[1.0, 0.0]],
                "documents": ["generation vector content"],
                "metadatas": [{
                    "source_id": "generation-vector-source",
                    "url": "generation-vector-source",
                    "content_sha256": "a" * 64,
                }],
                "model": "test-model",
                "dimensions": 2,
            },
        )
        assert vector_write.status_code == 200
        vector_query = client.post(
            "/api/v1/vector/collections/generation_test/query",
            json={
                "embedding": [1.0, 0.0], "top_k": 5, "dimensions": 2,
                "generation_id": "generation-cutover-test",
            },
        )
        assert vector_query.status_code == 200
        assert vector_query.json()["results"][0]["id"] == "generation-vector-1"

        metadata_update = client.patch(
            "/api/v1/vector/collections/generation_test/records/metadata",
            json={
                "ids": ["generation-vector-1"],
                "metadatas": [{"source_id": "generation-vector-source", "url": "generation-vector-source", "label": "updated"}],
            },
        )
        assert metadata_update.status_code == 200
        vector_query = client.post(
            "/api/v1/vector/collections/generation_test/query",
            json={
                "embedding": [1.0, 0.0], "top_k": 5, "dimensions": 2,
                "generation_id": "generation-cutover-test",
            },
        )
        assert vector_query.json()["results"][0]["metadata"]["label"] == "updated"

        vector_prune = client.post(
            "/api/v1/vector/collections/generation_test/records/prune",
            json={"url": "generation-vector-source", "keep_sha256": "0" * 64},
        )
        assert vector_prune.status_code == 200
        vector_query = client.post(
            "/api/v1/vector/collections/generation_test/query",
            json={
                "embedding": [1.0, 0.0], "top_k": 5, "dimensions": 2,
                "generation_id": "generation-cutover-test",
            },
        )
        assert vector_query.json()["results"] == []

        # Simulate an Index tombstone committed while downstream generation
        # cleanup has not yet completed. Retrieval must still fail closed.
        with sqlite3.connect(tmp_path / "generation-api.db") as connection:
            connection.execute(
                "UPDATE ensemble_index_sources SET tombstoned = 1 WHERE source_id = ?",
                ("generation-source-1",),
            )
        fail_closed = client.post("/api/v1/search/retrieve", json={
            "query": "searchable content", "limit": 10, "rerank": False,
        })
        assert fail_closed.status_code == 200
        assert all(hit["source_id"] != "generation-source-1" for hit in fail_closed.json()["results"])

        tombstone = client.post("/api/v1/index/tombstones", json={
            "source_id": "generation-source-1", "revision_sequence": 2,
        })
        assert tombstone.status_code == 200
        assert tombstone.json()["cleanup"]["status"] == "complete"

        knowledge_tombstone = client.post("/api/v1/index/tombstones", json={
            "source_id": "generation-knowledge-source", "revision_sequence": 2,
        })
        assert knowledge_tombstone.status_code == 200
        assert knowledge_tombstone.json()["cleanup"]["status"] == "complete"
        with sqlite3.connect(tmp_path / "generation-api.db") as connection:
            knowledge_row = connection.execute(
                "SELECT tombstoned FROM ensemble_knowledge_generation_records "
                "WHERE generation_id = ? AND source_id = ?",
                ("generation-cutover-test", "generation-knowledge-source"),
            ).fetchone()
        assert knowledge_row == (1,)

        after_delete = client.post("/api/v1/search/retrieve", json={
            "query": "searchable content", "limit": 10, "rerank": False,
        })
        assert after_delete.status_code == 200
        assert all(hit["source_id"] != "generation-source-1" for hit in after_delete.json()["results"])


def test_generation_api_bootstrap_tombstone_does_not_brick_rebuild(tmp_path):
    """Regression (2026-11-28 review finding 1): a tombstone issued while
    the migration-seeded bootstrap generation-0001 is active must be
    acknowledged, or its unacknowledged journal row is inherited by every
    rebuild and permanently blocks fence acquisition."""
    with _client(tmp_path) as client:
        ingested = client.post("/api/v1/ingest/documents", json={
            "source_id": "bootstrap-tombstone-source",
            "revision": 1,
            "title": "Bootstrap tombstone regression",
            "content": "Content that will be tombstoned before any rebuild.",
        })
        assert ingested.status_code == 201

        # Tombstone while the bootstrap generation is the active baseline
        # (the normal state until the first successful cutover).
        tombstoned = client.post("/api/v1/index/tombstones", json={
            "source_id": "bootstrap-tombstone-source",
            "revision_sequence": 1,
        })
        assert tombstoned.status_code == 200

        created = client.post(
            "/api/v1/index/generations",
            json={"generation_id": "generation-bootstrap-regression"},
        )
        assert created.status_code == 200

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-bootstrap-regression/copy/{capability}",
                json={"page_size": 10},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "complete"

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            response = client.post(
                f"/api/v1/index/generations/generation-bootstrap-regression/reconcile/{capability}",
                json={"page_size": 10},
            )
            assert response.status_code == 200
            assert response.json()["status"] == "caught_up"

        fenced = client.post(
            "/api/v1/index/generations/generation-bootstrap-regression/fence",
        )
        assert fenced.status_code == 200, fenced.text
        assert fenced.json()["generation_id"] == "generation-bootstrap-regression"


def test_generation_api_raw_writes_rejected_while_generation_building(tmp_path):
    """Regression (review finding 2): raw un-journaled write routes must
    fail closed while a rebuild candidate is building, or acknowledged
    writes silently vanish at cutover."""
    with _client(tmp_path) as client:
        created = client.post("/api/v1/index/generations", json={})
        assert created.status_code == 200

        # Raw document ingest is rejected during the build...
        raw = client.post("/api/v1/documents/records", json={
            "document": {
                "source_id": "raw-write-source", "revision": 1,
                "title": "Raw write", "content": "Must not be acknowledged.",
            },
        })
        assert raw.status_code == 409

        # ...as are raw vector upserts, metadata patches, prunes,
        # and direct (non-Index) source tombstones.
        upsert = client.put("/api/v1/vector/collections/raw_test/records", json={
            "ids": ["a"], "embeddings": [[0.1] * 8],
        })
        assert upsert.status_code == 409
        patch = client.patch("/api/v1/vector/collections/raw_test/records/metadata", json={
            "ids": ["a"], "metadatas": [{"x": 1}],
        })
        assert patch.status_code == 409
        tombstone = client.post("/api/v1/documents/sources/tombstone", json={
            "source_id": "anything",
        })
        assert tombstone.status_code == 409
        knowledge_tombstone = client.post("/api/v1/knowledge/sources/tombstone", json={
            "source_id": "anything",
        })
        assert knowledge_tombstone.status_code == 409

        # The journaled Index route keeps working (it is the supported
        # path during a build until the fence is acquired).
        revision = client.post("/api/v1/index/revisions", json={
            "source_id": "journaled-during-build", "revision_sequence": 1,
            "revision_id": "rev-1", "profiles": {"chunking": "window-v1@1"},
        })
        assert revision.status_code == 200


def test_generation_api_direct_tombstone_cannot_resurrect_at_cutover(tmp_path):
    """Regression (review finding 3): direct tombstone routes must be
    unusable while a generation is building, or content deleted through
    them reappears after cutover because the candidate never saw the
    delete. With the guard, deletion must go through the authoritative
    Index tombstone, which journals and reconciles."""
    with _client(tmp_path) as client:
        ingested = client.post("/api/v1/ingest/documents", json={
            "source_id": "resurrection-source", "revision": 1,
            "title": "Resurrection guard", "content": "Delete me properly.",
        })
        assert ingested.status_code == 201

        created = client.post("/api/v1/index/generations", json={})
        assert created.status_code == 200
        generation_id = created.json()["generation"]["generation_id"]

        # Direct tombstone during the build is rejected...
        direct = client.post("/api/v1/documents/sources/tombstone", json={
            "source_id": "resurrection-source",
        })
        assert direct.status_code == 409

        # ...so the caller uses the authoritative journaled route instead.
        authoritative = client.post("/api/v1/index/tombstones", json={
            "source_id": "resurrection-source", "revision_sequence": 1,
        })
        assert authoritative.status_code == 200
        assert authoritative.json()["decision"] == "tombstoned"

        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/copy/{capability}",
                        json={"page_size": 10})
        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/reconcile/{capability}",
                        json={"page_size": 10})

        fenced = client.post(f"/api/v1/index/generations/{generation_id}/fence")
        assert fenced.status_code == 200, fenced.text
        activated = client.post(f"/api/v1/index/generations/{generation_id}/activate")
        assert activated.status_code == 200, activated.text

        # The tombstoned content must not reappear after cutover.
        searched = client.post("/api/v1/search/retrieve", json={
            "query": "delete me properly", "limit": 10,
        })
        assert searched.status_code == 200
        source_ids = [r.get("source_id") for r in searched.json().get("results", [])]
        assert "resurrection-source" not in source_ids, source_ids




def test_generation_api_fence_error_path_is_retryable(tmp_path, monkeypatch):
    """Review finding 4: an exception between fence acquisition and
    activation must not permanently wedge fencing — a retry after the
    error must succeed without a process restart."""
    from ensemble.index_store import SqliteIndexStore

    with _client(tmp_path) as client:
        created = client.post("/api/v1/index/generations", json={})
        assert created.status_code == 200
        generation_id = created.json()["generation"]["generation_id"]
        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/copy/{capability}",
                        json={"page_size": 10})
        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/reconcile/{capability}",
                        json={"page_size": 10})

        # Inject a failure INSIDE the real fence flow: the second sealed
        # checkpoint write raises after the first already sealed — exactly
        # the mid-sealing crash window from the review.
        original = SqliteIndexStore.record_generation_checkpoint
        sealed_calls = {"n": 0}

        async def flaky(self, generation_id, capability, checkpoint, sealed=False):
            if sealed:
                sealed_calls["n"] += 1
                if sealed_calls["n"] == 2:
                    raise RuntimeError("injected mid-sealing failure")
            return await original(self, generation_id, capability, checkpoint,
                                  sealed=sealed)

        monkeypatch.setattr(SqliteIndexStore, "record_generation_checkpoint", flaky)
        first = client.post(f"/api/v1/index/generations/{generation_id}/fence")
        assert first.status_code == 409  # injected failure surfaces as conflict
        assert sealed_calls["n"] == 2
        monkeypatch.undo()

        # Without the fix this retry dies on "checkpoint is already
        # sealed"; with the unsealing error path it succeeds.
        retried = client.post(f"/api/v1/index/generations/{generation_id}/fence")
        assert retried.status_code == 200, retried.text
        status = client.get("/api/v1/index/generations")
        assert status.json()["build"]["activation_ready"] is True


def test_generation_api_superseded_revision_does_not_wedge_fence(tmp_path):
    """Review finding 5: a revision journaled but never acknowledged
    (crash window), then superseded by a tombstone, must not leave a
    permanently unacknowledgeable row that blocks fencing."""
    with _client(tmp_path) as client:
        # Revision 1 journaled; its knowledge flow stores the record but
        # the acknowledgement is lost (crash window simulated by going
        # through the raw index route first).
        journaled = client.post("/api/v1/index/revisions", json={
            "source_id": "crash-window-source", "revision_sequence": 1,
            "revision_id": "rev-1", "profiles": {"chunking": "window-v1@1"},
        })
        assert journaled.json()["decision"] == "accepted"
        stored = client.post("/api/v1/knowledge/records", json={
            "source_id": "crash-window-source", "revision_sequence": 1,
            "revision_id": "rev-1", "title": "Original", "content": "content",
            "provenance": {"origin": "test", "locator": "test://1"},
            "profiles": {"chunking": "window-v1@1"},
        })
        assert stored.json()["decision"] in {"accepted", "duplicate"}

        # A tombstone at seq 2 supersedes everything (and acknowledges
        # its own journal row via the fixed tombstone flow).
        tombstone = client.post("/api/v1/index/tombstones", json={
            "source_id": "crash-window-source", "revision_sequence": 2,
        })
        assert tombstone.json()["decision"] == "tombstoned"

        # The delayed retry of the original knowledge flow now gets
        # 'superseded' — with the fix it acknowledges the seq-1 row.
        stale_retry = client.post("/api/v1/knowledge/records", json={
            "source_id": "crash-window-source", "revision_sequence": 1,
            "revision_id": "rev-1", "title": "Original", "content": "content",
            "provenance": {"origin": "test", "locator": "test://1"},
            "profiles": {"chunking": "window-v1@1"},
        })
        assert stale_retry.json()["decision"] in {"superseded", "tombstoned"}

        # A full rebuild must still be able to fence — the crash-window
        # row did not permanently block it.
        created = client.post("/api/v1/index/generations", json={})
        generation_id = created.json()["generation"]["generation_id"]
        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/copy/{capability}",
                        json={"page_size": 10})
        for capability in ("index", "documents", "vectors", "knowledge", "memory"):
            client.post(f"/api/v1/index/generations/{generation_id}/reconcile/{capability}",
                        json={"page_size": 10})
        fenced = client.post(f"/api/v1/index/generations/{generation_id}/fence")
        assert fenced.status_code == 200, fenced.text

        # The operator escape hatch responds correctly; nothing is stale
        # here (the flows acknowledged everything), so zero is the right
        # answer — the route is exercised, not load-bearing in this run.
        remediation = client.post("/api/v1/index/changes/acknowledge", json={
            "source_id": "crash-window-source", "high_sequence": 2,
            "tombstoned": True,
        })
        assert remediation.status_code == 200
        assert remediation.json()["ok"] is True
        assert remediation.json()["acknowledged"] == 0



if __name__ == "__main__":

    unittest.main()
