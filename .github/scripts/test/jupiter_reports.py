"""Keep the original Jupiter evidence, but require the current suite to actually pass."""
import json
from pathlib import Path
import xml.etree.ElementTree as ET

REFERENCE = Path(__file__).with_name("jupiter-baseline.json")
# JUnit 5 classes that joined this job after the baseline.
ADDED = ("FileTreeConfigTest", "FileTreeParquetDummyTest", "StorageEngineClassLoaderTest",
         "HostUtilsTest", "FormatUtilsTest")


def jupiter_classes(reference=None):
    """The classes to run now that all tests use JUnit 5; includes replaced ones, which must be gone."""
    reference = reference or json.loads(REFERENCE.read_text(encoding="utf-8"))
    replaced = reference.get("replaced", {})
    methods = [*reference["result"]["methods"], *reference["required_current"], *replaced, *replaced.values()]
    return sorted({method.split("#")[0].rsplit(".", 1)[1] for method in methods} | set(ADDED))


def clear_reports(root):
    # Only generated XML in this module; never delete the source tree or audit archives.
    for report in (root / "dataSource/filesystem/target/surefire-reports").glob("TEST-*.xml"):
        report.unlink()


def filesystem_results(root):
    failures, methods = {}, set()
    for report in (root / "dataSource/filesystem/target/surefire-reports").glob("TEST-*.xml"):
        suite = ET.parse(report).getroot()
        if ".filesystem." not in suite.get("name", ""):
            continue
        for case in suite.iter("testcase"):
            key = case.get("classname", suite.get("name")) + "#" + case.get("name")
            if key in methods:
                raise ValueError("Duplicate Jupiter method: " + key)
            if case.find("skipped") is not None:
                raise ValueError("Skipped Jupiter method: " + key)
            methods.add(key)
            for kind in ("failure", "error"):
                problem = case.find(kind)
                if problem is not None:
                    failures[key] = dict(kind=kind, type=problem.get("type"), message=problem.get("message"))
    return {"methods": sorted(methods), "failures": failures}


def verify_jupiter(before, after, reference=None):
    reference = reference or json.loads(REFERENCE.read_text(encoding="utf-8"))
    if before != reference["result"]:
        raise ValueError("Original Jupiter evidence changed or is incomplete")
    if after["failures"]:
        raise ValueError("Current Jupiter failures/errors: " + json.dumps(after["failures"], sort_keys=True))
    # A method that tested a removed storage structure must run on its replacement instead.
    replaced = reference.get("replaced", {})
    required = ((set(before["methods"]) - {reference["abstract_fixture"]} - set(replaced))
                | set(replaced.values()) | set(reference["required_current"]))
    missing = required - set(after["methods"])
    if missing:
        raise ValueError("Missing current Jupiter methods: " + ", ".join(sorted(missing)))
    stale = set(replaced) & set(after["methods"])
    if stale:
        raise ValueError("Replaced Jupiter methods still ran: " + ", ".join(sorted(stale)))
    if reference["abstract_fixture"] in after["methods"]:
        raise ValueError("The abstract fixture must only run through concrete subclasses")
