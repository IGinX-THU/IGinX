"""Run one explicitly selected Python acceptance test and retain a JUnit report."""

import argparse
from pathlib import Path
import time
import unittest
import xml.etree.ElementTree as ET


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test")
    parser.add_argument("report")
    args = parser.parse_args()
    suite = unittest.defaultTestLoader.loadTestsFromName(args.test)
    if suite.countTestCases() != 1:
        parser.error("Exactly one test method must be selected")
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    seconds = str(time.monotonic() - started)
    xml = ET.Element("testsuite", name=args.test, tests=str(result.testsRun),
                     failures=str(len(result.failures)), errors=str(len(result.errors)),
                     skipped=str(len(result.skipped)), time=seconds)
    classname, method = args.test.rsplit(".", 1)
    case = ET.SubElement(xml, "testcase", classname=classname, name=method, time=seconds)
    for kind, entries in (("failure", result.failures), ("error", result.errors), ("skipped", result.skipped)):
        for _, message in entries:
            ET.SubElement(case, kind).text = message
    path = Path(args.report)
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(xml).write(path, encoding="utf-8", xml_declaration=True)
    return 0 if result.wasSuccessful() and not result.skipped and result.testsRun == 1 else 1


if __name__ == "__main__":
    raise SystemExit(main())
