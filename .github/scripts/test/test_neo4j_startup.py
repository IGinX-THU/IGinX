import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "neo4j_ci", Path(__file__).resolve().parents[1] / "dataSources/neo4j_ci.py")
neo4j = importlib.util.module_from_spec(spec)
spec.loader.exec_module(neo4j)


class Neo4jStartupTests(unittest.TestCase):
    def test_three_instances_have_separate_ports_and_bounded_memory(self):
        with tempfile.TemporaryDirectory() as directory:
            for port in (7687, 7688, 7689):
                instance = Path(directory) / str(port)
                (instance / "conf").mkdir(parents=True)
                config = instance / "conf/neo4j.conf"
                config.write_text("server.http.enabled=true\n#server.memory.heap.max_size=512m\n"
                                  "server.bolt.listen_address=:7687\n", encoding="utf-8")
                neo4j.configure(instance, port, 3)
                neo4j.configure(instance, port, 3)
                settings = dict(line.split("=", 1) for line in config.read_text().splitlines())
                self.assertEqual(len(settings), len(config.read_text().splitlines()))
                self.assertEqual(":" + str(port), settings["server.bolt.listen_address"])
                self.assertEqual(":1" + str(port), settings["server.http.listen_address"])
                self.assertEqual("1g", settings["server.memory.heap.max_size"])
                self.assertEqual("256m", settings["server.memory.pagecache.size"])
                self.assertEqual("true", settings["server.http.enabled"])

    def test_single_instance_keeps_existing_memory_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            instance = Path(directory)
            (instance / "conf").mkdir()
            config = instance / "conf/neo4j.conf"
            config.write_text("#server.memory.heap.max_size=512m\n", encoding="utf-8")
            neo4j.configure(instance, 7687, 1)
            self.assertIn("#server.memory.heap.max_size=512m", config.read_text())
            self.assertNotIn("server.memory.pagecache.size", config.read_text())

    def test_open_port_alone_cannot_pass_readiness(self):
        for response in ({"errors": [{"code": "DatabaseUnavailable"}], "results": []},
                         {"errors": [], "results": []}):
            with self.subTest(response=response), patch.object(neo4j.socket, "create_connection"), \
                    patch.object(neo4j.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(response).encode())):
                self.assertFalse(neo4j.probe(7687, 1))

    def test_readiness_requires_authenticated_query_result(self):
        response = {"errors": [], "results": [{"data": [{"row": [1], "meta": [None]}]}]}
        with patch.object(neo4j.socket, "create_connection") as connect, \
                patch.object(neo4j.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(response).encode())) as send:
            self.assertTrue(neo4j.probe(7688, 1))
            connect.assert_called_once_with(("127.0.0.1", 7688), timeout=1)
            request = send.call_args.args[0]
            self.assertEqual("http://127.0.0.1:17688/db/neo4j/tx/commit", request.full_url)
            self.assertEqual("Basic bmVvNGo6bmVvNGp0ZXN0", request.get_header("Authorization"))
            self.assertEqual("RETURN 1", json.loads(request.data)["statements"][0]["statement"])

    def wait_for(self, ready_after):
        ticks = [0]
        def sleep(seconds):
            ticks[0] += seconds
        def check(port, timeout):
            if ticks[0] < ready_after:
                raise ConnectionRefusedError("fixture database is not ready")
            return True
        with patch.object(neo4j, "diagnostics") as diagnostics:
            code = neo4j.wait("unused", 7687, 4, check, lambda: ticks[0], sleep)
        return code, ticks[0], diagnostics.call_count

    def test_final_poll_accepts_a_database_that_just_became_ready(self):
        self.assertEqual((0, 4, 0), self.wait_for(4))

    def test_dead_database_fails_with_diagnostics_within_deadline(self):
        self.assertEqual((1, 4, 1), self.wait_for(5))

    def test_bad_configuration_is_rejected(self):
        for port, instances in ((0, 1), (90000, 1), (7687, 0)):
            with self.subTest(port=port, instances=instances), self.assertRaises(ValueError):
                neo4j.configure("unused", port, instances)
        with self.assertRaises(ValueError):
            neo4j.wait("unused", 7687, 0)


if __name__ == "__main__":
    unittest.main()
