import csv
import itertools
from pathlib import Path
import tempfile
import unittest

from inflight_reports import verify_samples


class InFlightReportTests(unittest.TestCase):
    def test_complete_inventory_and_rejected_mutations(self):
        fields = "backend,round,change,node,session,status,latency_ms,storage_released".split(",")
        valid = [dict(zip(fields, ("etcd", round_, change, node, session, "401", "100", "false")))
                 for round_, change, node, session in itertools.product(range(20), ("GRANT", "ALTER", "DROP"), range(3), range(2))]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "measurements.csv"
            def write(rows):
                with path.open("w", newline="") as out:
                    writer = csv.DictWriter(out, fieldnames=fields)
                    writer.writeheader()
                    writer.writerows(rows)
            write(valid)
            self.assertEqual(100, verify_samples(path, "etcd"))
            bad = [valid[:-1], valid + [valid[0]]]
            for key, value in (("latency_ms", "5000"), ("status", "200"), ("storage_released", "true"), ("backend", "zookeeper")):
                bad.append([dict(valid[0], **{key: value}), *valid[1:]])
            for rows in bad:
                write(rows)
                with self.assertRaises(ValueError): verify_samples(path, "etcd")
