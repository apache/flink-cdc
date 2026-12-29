#!/usr/bin/env python3

import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

MODULES_CORE = [
    "flink-cdc-cli",
    "flink-cdc-common",
    "flink-cdc-composer",
    "flink-cdc-runtime",
    "flink-cdc-pipeline-model/flink-cdc-pipeline-model-openai-compatible",
    "flink-cdc-e2e-tests/flink-cdc-e2e-utils",
    "flink-cdc-python",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-values"
]

MODULES_PIPELINE_CONNECTORS = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-doris",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-elasticsearch",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-iceberg",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-kafka",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-maxcompute",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oceanbase",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-maxcompute",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-paimon",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-starrocks",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-fluss",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-hudi",
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-values"
]

MODULES_MYSQL_SOURCE = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-mysql-cdc"
]

MODULES_MYSQL_PIPELINE = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql"
]

MODULES_POSTGRES_SOURCE = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-postgres-cdc"
]

MODULES_POSTGRES_PIPELINE = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres"
]

MODULES_ORACLE = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-oracle-cdc"
]

MODULES_ORACLE_PIPELINE = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle"
]

MODULES_MONGODB = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mongodb-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-mongodb-cdc"
]

MODULES_SQLSERVER = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-sqlserver-cdc"
]

MODULES_TIDB = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-tidb-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-tidb-cdc"
]

MODULES_OCEANBASE_SOURCE = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oceanbase-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-oceanbase-cdc"
]

MODULES_OCEANBASE_PIPELINE = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oceanbase"
]

MODULES_DB2 = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-db2-cdc"
]

MODULES_VITESS = [
    "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-vitess-cdc",
    "flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-vitess-cdc"
]

MODULES_DORIS = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-doris"
]

MODULES_STARROCKS = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-starrocks"
]

MODULES_ICEBERG = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-iceberg"
]

MODULES_KAFKA = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-kafka"
]

MODULES_PAIMON = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-paimon"
]

MODULES_ELASTICSEARCH = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-elasticsearch"
]

MODULES_MAXCOMPUTE = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-maxcompute"
]

MODULES_FLUSS = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-fluss"
]

MODULES_HUDI = [
    "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-hudi"
]

MODULES_PIPELINE_E2E = [
    "flink-cdc-e2e-tests/flink-cdc-pipeline-e2e-tests"
]

MODULES_SOURCE_E2E = [
    "flink-cdc-e2e-tests/flink-cdc-source-e2e-tests"
]

ALL_MODULES = set(
    MODULES_CORE +
    MODULES_PIPELINE_CONNECTORS +
    MODULES_MYSQL_SOURCE +
    MODULES_MYSQL_PIPELINE +
    MODULES_POSTGRES_SOURCE +
    MODULES_POSTGRES_PIPELINE +
    MODULES_ORACLE +
    MODULES_ORACLE_PIPELINE +
    MODULES_MONGODB +
    MODULES_SQLSERVER +
    MODULES_TIDB +
    MODULES_OCEANBASE_SOURCE +
    MODULES_OCEANBASE_PIPELINE +
    MODULES_DB2 +
    MODULES_VITESS +
    MODULES_DORIS +
    MODULES_STARROCKS +
    MODULES_ICEBERG +
    MODULES_KAFKA +
    MODULES_PAIMON +
    MODULES_ELASTICSEARCH +
    MODULES_MAXCOMPUTE +
    MODULES_FLUSS +
    MODULES_HUDI +
    MODULES_PIPELINE_E2E +
    MODULES_SOURCE_E2E
)


def modules(alias):
    return globals()['MODULES_' + alias.upper().replace('-', '_').replace('.', '_')]


# Only connectors with equivalent unit-test coverage on both Flink lines.
SOURCES = ("mysql-source", "mongodb", "postgres-source", "oracle", "db2")
PIPELINES = ("mysql-pipeline", "postgres-pipeline", "oracle-pipeline", "oceanbase-pipeline",
             "starrocks", "kafka", "paimon", "iceberg", "doris", "elasticsearch", "fluss", "maxcompute")
CONNECTORS = {modules(alias)[0]: alias for alias in SOURCES + PIPELINES}


def git(*args):
    return subprocess.check_output(["git", *args]).decode()


def classify(diff):
    # --no-renames represents a rename as delete/add. Only regular-file
    # modifications to existing files in one connector are eligible.
    parts = diff.split("\0")
    if parts.pop() or not parts or len(parts) % 2:
        return "", "Empty or incomplete diff"
    connector = ""
    production = False
    for meta, path in zip(parts[::2], parts[1::2]):
        if not re.fullmatch(r":100644 100644 [a-f0-9]+ [a-f0-9]+ M", meta):
            return "", "Unsupported change type or file mode"
        match = re.fullmatch(r"(.+)/src/(main|test)/java/org/apache/flink/cdc/connectors/"
                             r"(\w+)/(?:\w+/)*(\w+)\.java", path)
        if not match:
            return "", "Outside supported connector Java files"
        module, scope, name, cls = match.groups()
        if scope == "test" and not cls.endswith(("Test", "ITCase", "TestBase")):
            return "", "Unreviewed test helper"
        production |= scope == "main"
        if module not in CONNECTORS or CONNECTORS[module].split("-")[0] != name:
            return "", "Unsupported module"
        if connector and connector != module:
            return "", "Multiple modules"
        connector = module
    return connector, "main" if production else "test"


def reverse_dependencies():
    # Include profiles and dependency-plugin copies, which are not present in
    # dependency:tree.
    graph = defaultdict(set)
    for path in git("ls-files", "-z", "*pom.xml").split("\0"):
        if not path:
            continue
        for element in ET.parse(path).iter():
            if element.tag.split("}")[-1] not in ("dependency", "artifactItem"):
                continue
            artifact = element.findtext("{*}artifactId")
            test = (element.findtext("{*}type") == "test-jar" or
                    element.findtext("{*}classifier") == "tests")
            graph[artifact].add((os.path.dirname(path), test))
    return graph


def affected_modules(module, production, graph):
    """Follow all reverse edges for production, only test JAR edges for tests."""
    pending = [module]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        for consumer, test in graph.get(os.path.basename(current), ()):
            if production or test:
                pending.append(consumer)
    return seen


def pipeline_stages(name, stages):
    # Shared fixtures and connectors without an isolated suite need every stage.
    if name in ("mysql", "starrocks"):
        return stages
    paths = git("grep", "-Fil", name, "--", MODULES_PIPELINE_E2E[0] + "/src/test/java")
    selected = set()
    for path in paths.splitlines():
        if name == "oracle" and "/utils/" in path:
            if name not in Path(path).read_text().lower().replace("-doracle.jdbc", ""):
                continue
        matches = set(Path(path).parts) & set(stages)
        if not matches:
            return stages
        selected.update(matches)
    return sorted(selected) or stages


GROUPS = {
    "common": ["common", "common_2_x"],
    "source": ["source-ut", "source-ut-2-x"],
    "pipeline": ["pipeline-ut", "pipeline-connectors-ut-2-x"],
    "stages": ["pipeline_e2e", "pipeline_e2e_2_x"],
    "source_e2e": ["source_e2e"],
}


def plan(module, scope, graph, stages):
    affected = affected_modules(module, scope == "main", graph)
    alias = CONNECTORS[module]
    source = [alias] if alias in SOURCES else []
    pipeline = [alias] if alias in PIPELINES else []
    name = alias.split("-")[0]
    if source and name + "-pipeline" in PIPELINES:
        pipeline.append(name + "-pipeline")
    if alias == "mysql-source" and scope == "main":
        source.append("oceanbase-source")
        pipeline.append("oceanbase-pipeline")

    # Require the reviewed closure, including SQL packaging and test JARs.
    expected = {modules(a)[0] for a in source + pipeline}
    if scope == "main":
        expected.update(modules(a)[1] for a in source)
    elif alias == "oracle":
        # Also run Oracle pipeline tests even though they use the main JAR only.
        expected.remove(MODULES_ORACLE_PIPELINE[0])
    if source and (scope == "main" or alias != "postgres-source"):
        expected.update(MODULES_SOURCE_E2E)
    if pipeline and (scope == "main" or alias not in
                     ("elasticsearch", "fluss", "maxcompute", "oceanbase-pipeline")):
        expected.update(MODULES_PIPELINE_E2E)
    if affected != expected:
        raise ValueError("Unrecognized downstream dependencies")
    selected = []
    if MODULES_PIPELINE_E2E[0] in affected:
        selected = pipeline_stages(name, stages)
    required = dict(source=source, pipeline=pipeline, stages=selected,
                    source_e2e=MODULES_SOURCE_E2E[0] in affected)
    skip = [job for group, jobs in GROUPS.items() if not required.get(group) for job in jobs]
    return dict(source=source, pipeline=pipeline, stages=selected, skip=skip)


def select(env):
    if env.get("GITHUB_EVENT_NAME") != "pull_request" or env.get("FULL") == "true":
        return {}, "Non-PR or full run requested"
    base, head = env.get("BASE", ""), env.get("HEAD_SHA", "")
    try:
        if not all(re.fullmatch("[a-f0-9]{40}", ref) for ref in (base, head)):
            return {}, "Missing PR revisions"
        if git("rev-parse", "--is-shallow-repository").strip() != "false":
            return {}, "Shallow checkout"
        bases = git("merge-base", "--all", base, head).splitlines()
        if len(bases) != 1:
            return {}, "Ambiguous merge base"
        module, scope = classify(git("diff", "--no-renames", "--raw", "-z", bases[0], head))
        if not module:
            return {}, scope
        return plan(module, scope, reverse_dependencies(), json.loads(env["STAGES"])), f"{module} ({scope})"
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError, ET.ParseError):
        return {}, "Cannot verify diff or dependencies"


def check(needs, jobs, env):
    groups = {job for jobs in GROUPS.values() for job in jobs}
    if needs.keys() != groups | {"selection", "license_check"}:
        raise SystemExit("Unexpected job groups")
    outputs = needs["selection"]["outputs"]
    skip = json.loads(outputs.get("skip") or "[]")
    for job, data in needs.items():
        if data["result"] != ("skipped" if job in skip else "success"):
            raise SystemExit(f"Unexpected result for {job}: {data['result']}")
    # Verify reduced plans independently of the skip list used by job conditions.
    if not skip and (outputs.get("source") or outputs.get("pipeline") or
                     outputs.get("stages", env["STAGES"]) != env["STAGES"]):
        raise SystemExit("Incomplete full matrix")
    if skip:
        plan_outputs, _ = select(env)
        if not plan_outputs or plan_outputs != {k: json.loads(outputs[k]) for k in plan_outputs}:
            raise SystemExit("Selection does not match the PR diff")

    flink = json.loads(env["FLINK_1"])
    flink2 = json.loads(env["FLINK_2"])
    expected = {"selection", "License Check"}
    for versions, axis in [(flink, "PIPELINE"), (json.loads(env["FLINK_2_UT"]), "PIPELINE_2")]:
        for version in versions:
            for alias in json.loads(env["SOURCE"]) + json.loads(env[axis]):
                expected.add(f"{version}, {alias}")
    if not skip:
        expected.update(f"{v}, core" for v in flink + flink2)
    if "source_e2e" not in skip:
        expected.update(f"{v}, source_e2e" for v in flink)
    for stage in json.loads(outputs.get("stages") or env["STAGES"]):
        expected.update(f"{v}, pipeline_e2e, {stage}" for v in flink + flink2)

    # Partial reruns retain successes from jobs that were not rerun.
    latest = {}
    for job in sorted(jobs, key=lambda j: (j["run_attempt"], j["id"])):
        coordinate = job["name"].split("-flink-", 1)[-1]
        latest[coordinate] = job["conclusion"]
    missing = sorted(key for key in expected if latest.get(key) != "success")
    if missing:
        raise SystemExit(f"Missing successful jobs: {missing}")


def main():
    mode = sys.argv[1]
    if mode == "select":
        outputs, reason = select(os.environ)
        report = f"### CI selection: {reason}\n\n{json.dumps(outputs) if outputs else 'Full matrix'}"
        print(report)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(report, file=summary)
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            for key, value in outputs.items():
                print(f"{key}={json.dumps(value)}", file=out)
    elif mode == "check":
        jobs = [job for page in json.load(sys.stdin) for job in page["jobs"]]
        check(json.loads(os.environ["NEEDS"]), jobs, os.environ)
    elif mode in ("compile", "test"):
        selected = set()
        for alias in sys.argv[2].split(", "):
            if mode == "compile" and alias in ("source_e2e", "pipeline_e2e"):
                selected.update(ALL_MODULES)
            else:
                selected.update(modules(alias))
        print(",".join(selected))
    else:
        raise RuntimeError(f"Unexpected mode: {mode}")


if __name__ == "__main__":
    main()
