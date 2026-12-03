"""Validate the exact runtime counterexample inventory, not a passing aggregate count."""
import json
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
REFERENCE = Path(__file__).with_name("security-controls-baseline.json")
GROUPS = {"permissions", "gateways", "reserved", "sessions", "internal", "metadata",
          "metadata-etcd", "configuration", "replicas", "cancellation"}
METHODS = {
    "PairedPermissionControlsIT": "everyDeniedSqlAndRpcCellHasAPairedRuntimeControl",
    "PairedGatewayControlsIT": "allRestRoutesAndMqttCredentialPermissionBoundaries",
    "PairedReservedControlsIT": "explicitWildcardCompositeAndCsvOperations",
    "PairedSessionControlsIT": "invalidSessionsEveryEntryAndForeignResources",
    "PairedInternalControlsIT": "allFourInternalMethodsRejectMissingAndIncorrectCredentials",
    "PairedMetadataControlsIT": "anonymousMetadataReadWriteDeleteAndRootCreation",
    "PairedConfigurationControlsIT": "everyInvalidSecurityConfigurationRejectsStartup",
    "PairedReplicaControlsIT": "insufficientEnginesCannotSilentlyReduceConfiguredCopies",
    "PairedCancellationControlsIT": "originalCallHasARealBeforeAndAfterCounterexampleOnBothBackends",
}


def rows(path, phase):
    result = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("phase") != phase or not isinstance(row.get("unchanged"), bool):
            raise ValueError("Invalid phase or missing side-effect check: " + str(path))
        key = row.get("id")
        if not isinstance(key, str) or not key or key in result:
            raise ValueError("Missing/duplicate control ID: " + str(key))
        value = row.get("value", row.get("status"))
        if not isinstance(value, (str, int)):
            raise ValueError("Missing observed outcome: " + key)
        result[key] = dict(value=str(value), unchanged=row["unchanged"])
    if not result:
        raise ValueError("Empty counterexample report: " + str(path))
    return result


def verify_reports(directory):
    for name, method in METHODS.items():
        path = directory / ("TEST-cn.edu.tsinghua.iginx.filesystem.security." + name + ".xml")
        suite = ET.parse(path).getroot()
        cases = list(suite.iter("testcase"))
        if (len(cases) != 1 or cases[0].get("name") != method
                or any(int(suite.get(kind, "0")) for kind in ("failures", "errors", "skipped"))
                or any(cases[0].find(kind) is not None for kind in ("failure", "error", "skipped"))):
            raise ValueError("Missing, failed or skipped paired method: " + name)


def verify(directory, reference=None):
    reference = reference or json.loads(REFERENCE.read_text(encoding="utf-8"))
    if set(reference["groups"]) != GROUPS:
        raise ValueError("Every counterexample group must remain mandatory")
    summary = {}
    for group, expected in reference["groups"].items():
        before = rows(directory / (group + "-before.jsonl"), "before")
        after = rows(directory / (group + "-after.jsonl"), "after")
        if set(before) != set(after) or set(before) != set(expected["before"]) or set(after) != set(expected["after"]):
            raise ValueError("Missing or unexpected controls: " + group)
        if before != expected["before"]:
            raise ValueError("Original runtime behavior changed: " + group)
        if after != expected["after"] or not all(row["unchanged"] for row in after.values()):
            raise ValueError("Current outcome or protected-state check failed: " + group)
        summary[group] = {"controls": len(after), "changed_outcomes": sum(before[key] != after[key] for key in after)}
    return {"baseline": reference["baseline"], "groups": summary,
            "controls": sum(row["controls"] for row in summary.values())}


if __name__ == "__main__":
    print(json.dumps(verify(ROOT / "target/security-baseline"), indent=2))
