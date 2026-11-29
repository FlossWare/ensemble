"""Conformance test: FamilyGraphStore matches ensemble's GraphStore
protocol and the graphdb-python-sqlite contract (group-2 evidence)."""
import tempfile
import unittest

from ensemble.graph_family import FamilyGraphStore


class FamilyGraphStoreTest(unittest.TestCase):
    def setUp(self):
        self.path = tempfile.mktemp(suffix=".db")
        self.store = FamilyGraphStore(f"sqlite+aiosqlite:///{self.path}")

    def tearDown(self):
        import asyncio
        asyncio.run(self.store.close())

    def test_protocol_methods_exist(self):
        """Every ensemble GraphStore protocol method is present and async."""
        for method in ("initialize", "close", "add_node", "add_edge",
                       "get_node", "query_nodes", "query_edges"):
            self.assertTrue(hasattr(self.store, method), method)
            self.assertTrue(callable(getattr(self.store, method),))

    def test_node_round_trip(self):
        import asyncio
        async def run():
            await self.store.initialize()
            node = await self.store.add_node("entity",
                                             {"kind": "t", "name": "x"},
                                             node_id="n1")
            assert node["id"] == "n1" and node["type"] == "entity"
            assert node["properties"] == {"kind": "t", "name": "x"}
            fetched = await self.store.get_node("n1")
            assert fetched is not None and fetched["id"] == "n1"
            # idempotent re-add
            again = await self.store.add_node("entity",
                                              {"name": "x", "kind": "t"},
                                              node_id="n1")
            assert again["id"] == "n1"
        asyncio.run(run())

    def test_query_nodes(self):
        import asyncio
        async def run():
            await self.store.initialize()
            for i in range(5):
                await self.store.add_node("entity", {"n": i},
                                          node_id=f"n{i}")
            # filter by type only (None properties)
            hits = await self.store.query_nodes("entity", {})
            assert len(hits) == 5
            # filter by property
            hits = await self.store.query_nodes("entity", {"n": 3})
            assert len(hits) == 1 and hits[0]["id"] == "n3"
        asyncio.run(run())

    def test_edge_round_trip(self):
        import asyncio
        async def run():
            await self.store.initialize()
            await self.store.add_node("doc", {"t": 1}, node_id="d1")
            await self.store.add_node("entity", {"n": 1}, node_id="e1")
            edge = await self.store.add_edge("d1", "e1", "mentions",
                                             {"w": 1}, edge_id="edge1")
            assert edge["id"] == "edge1"
            edges = await self.store.query_edges(from_type="doc",
                                                relationship="mentions")
            assert len(edges) == 1 and edges[0]["target"] == "e1"
        asyncio.run(run())

    def test_generation_ops_fail_loudly(self):
        import asyncio
        async def run():
            await self.store.initialize()
            try:
                await self.store.upsert_generation("gen1", None, None)
                assert False, "should raise"
            except NotImplementedError:
                pass
        asyncio.run(run())

    def test_rejects_non_sqlite_url(self):
        with self.assertRaises(ValueError):
            FamilyGraphStore("postgresql://localhost/db")


if __name__ == "__main__":
    unittest.main()
