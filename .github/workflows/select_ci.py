# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Select CI jobs for a single connector and its downstream consumers."""

import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple

ROOT = "flink-cdc-connect/flink-cdc-source-connectors/"
PIPELINE = "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-"
SOURCE_E2E = "flink-cdc-e2e-tests/flink-cdc-source-e2e-tests"
PIPELINE_E2E = "flink-cdc-e2e-tests/flink-cdc-pipeline-e2e-tests"
VERSIONS = ("1.20.6", "2.2.2", "2.3.1", "2.4.0")
ALL_STAGES = ("stage1", "stage2", "stage3")


class Route(NamedTuple):
    source: str
    pipeline: str
    source_e2e: bool
    stages: tuple


# MySQL fixtures are used by both E2E base classes. Oracle's pipeline
# connector uses the main jar only, but keep its tests as a precaution.
ROUTES = {
    "mysql": Route("mysql-source", "mysql-pipeline", True, ALL_STAGES),
    "mongodb": Route("mongodb", "", True, ()),
    "postgres": Route("postgres-source", "postgres-pipeline", False, ("stage3",)),
    "oracle": Route("oracle", "oracle-pipeline", True, ("stage3",)),
    "db2": Route("db2", "", True, ()),
}
# Pipeline tests do not change the upstream source jar. Keep every stage
# for MySQL (shared fixtures) and StarRocks (no isolated stage).
# Values runs in core, SQL Server has no separate CI alias, and Hudi has
# different version coverage. Leave all three on the full path.
PIPELINE_STAGES = {
    "mysql": ALL_STAGES, "starrocks": ALL_STAGES,
    "postgres": ("stage3",), "oracle": ("stage3",),
    "kafka": ("stage2",), "paimon": ("stage1", "stage2"), "iceberg": ("stage2",),
    "doris": ("stage2",),
    # No Pipeline E2E test-jar consumer. Production jars are unchanged.
    "elasticsearch": (), "fluss": (), "maxcompute": (), "oceanbase": (),
}
for name, stages in PIPELINE_STAGES.items():
    alias = name + "-pipeline" if name in ("mysql", "postgres", "oracle", "oceanbase") else name
    ROUTES["pipeline:" + name] = Route("", alias, False, stages)

# Production includes test coverage, plus SQL packaging and reverse dependencies.
# OceanBase builds on MySQL. Keep the two modules in separate matrix cells.
for key, tests in list(ROUTES.items()):
    if key.startswith("pipeline:"):
        stages = tests.stages or (("stage2",) if key in ("pipeline:fluss", "pipeline:elasticsearch")
                                  else ("stage3",))
        production = tests._replace(stages=stages)
    elif key == "mysql":
        production = Route("mysql-source oceanbase-source", "mysql-pipeline oceanbase-pipeline",
                           True, ALL_STAGES)
    else:
        production = tests._replace(source_e2e=True)
    ROUTES["main:" + key] = production

GROUPS = {"selection", "license_check", "common", "common_2_x", "source-ut",
          "source-ut-2-x", "pipeline-ut", "pipeline-connectors-ut-2-x",
          "pipeline_e2e", "pipeline_e2e_2_x", "source_e2e"}


def git(*args):
    return subprocess.check_output(["git", *args]).decode()


def classify(diff):
    # --no-renames represents a rename as delete/add. Only regular-file
    # modifications to existing tests in one connector are eligible.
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
        if module == PIPELINE + name:
            key = "pipeline:" + name
        elif module == ROOT + f"flink-connector-{name}-cdc":
            key = name
        else:
            return "", "Unknown module"
        if key not in ROUTES or connector and connector != key:
            return "", "Unsupported or mixed changes"
        connector = key
    if production:
        return "main:" + connector, f"{connector} production and downstream tests"
    return connector, f"{connector} tests only"


@lru_cache(maxsize=1)
def reverse_dependencies():
    # Include profiles and dependency-plugin copies, which are not present in
    # dependency:tree. Unknown downstream modules invalidate the reduced plan.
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


def downstream(module, production):
    graph = reverse_dependencies()
    pending = [module]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        for consumer, test in graph[os.path.basename(current)]:
            if production or test:
                pending.append(consumer)
    return seen - {module}


def dependencies_known(key):
    route = ROUTES[key]
    production = key.startswith("main:")
    name = key.split(":")[-1]
    module = ROOT + f"flink-connector-{name}-cdc" if route.source else PIPELINE + name
    expected = set()
    if route.source_e2e:
        expected.add(SOURCE_E2E)
    if route.source and production:
        expected.add(ROOT + f"flink-sql-connector-{name}-cdc")
        if name == "mysql":
            expected.update((ROOT + "flink-connector-oceanbase-cdc",
                             ROOT + "flink-sql-connector-oceanbase-cdc", PIPELINE + "oceanbase"))
    if route.source and route.pipeline and (production or name != "oracle"):
        expected.add(PIPELINE + name)
    if route.stages:
        expected.add(PIPELINE_E2E)
        if route.stages != ALL_STAGES:
            files = git("grep", "-Fil", name, "--", PIPELINE_E2E + "/src/test/java")
            for path in files.splitlines():
                # Ignore the JVM property -Doracle.jdbc.timezoneAsRegion.
                if name == "oracle" and "/utils/" in path:
                    if name not in Path(path).read_text().lower().replace("-doracle.jdbc", ""):
                        continue
                if not any(f"/{stage}/" in path for stage in route.stages):
                    return False
    return downstream(module, production) == expected


def select(env):
    if env.get("GITHUB_EVENT_NAME") != "pull_request" or env.get("FULL") == "true":
        return "", "Non-PR or full run requested"
    base, head = env.get("BASE", ""), env.get("HEAD_SHA", "")
    try:
        if not all(re.fullmatch("[a-f0-9]{40}", ref) for ref in (base, head)):
            return "", "Missing PR revisions"
        if git("rev-parse", "--is-shallow-repository").strip() != "false":
            return "", "Shallow checkout"
        bases = git("merge-base", "--all", base, head).splitlines()
        if len(bases) != 1:
            return "", "Ambiguous merge base"
        connector, reason = classify(git("diff", "--no-renames", "--raw", "-z", bases[0], head))
        if connector and not dependencies_known(connector):
            return "", "Unrecognized connector dependencies"
        return connector, reason
    except (OSError, subprocess.CalledProcessError, UnicodeError, ET.ParseError):
        return "", "Cannot verify diff or dependencies"


def skipped(route):
    groups = {"common", "common_2_x"}
    if not route.source:
        groups.update(("source-ut", "source-ut-2-x"))
    if not route.source_e2e:
        groups.add("source_e2e")
    if not route.pipeline:
        groups.update(("pipeline-ut", "pipeline-connectors-ut-2-x"))
    if not route.stages:
        groups.update(("pipeline_e2e", "pipeline_e2e_2_x"))
    return groups


def cells(route):
    yield "License Check"
    if route.source_e2e:
        yield f"Source E2E Tests / jdk11-flink-{VERSIONS[0]}, source_e2e"
    for version in VERSIONS:
        suffix = "" if version == VERSIONS[0] else " 2.x"
        prefix = f" / jdk11-flink-{version}, "
        for stage in route.stages:
            yield "Pipeline E2E Tests" + suffix + prefix + "pipeline_e2e, " + stage
        if version in (VERSIONS[0], VERSIONS[-1]):
            for source in route.source.split():
                yield "Source Unit Tests" + suffix + prefix + source
            for pipeline in route.pipeline.split():
                name = "Pipeline Unit Tests" if not suffix else "Pipeline Connectors Unit Tests 2.x"
                yield name + prefix + pipeline


def check(needs, route, jobs):
    expected = dict.fromkeys(GROUPS, "success")
    if route:
        expected.update(dict.fromkeys(skipped(route), "skipped"))
    actual = {job: value["result"] for job, value in needs.items()}
    if actual != expected:
        raise SystemExit(f"Expected {expected}, got {actual}")
    if route:
        successful = {job["name"] for job in jobs if job["conclusion"] == "success"}
        missing = set(cells(route)) - successful
        if missing:
            raise SystemExit(f"Missing successful jobs: {sorted(missing)}")


def plan(env):
    connector, reason = select(env)
    route = ROUTES.get(connector)
    report = [f"### CI selection: {reason}"]
    if route:
        names = list(cells(route))
        report += [f"Selected ({len(names)} jobs):"] + ["- " + n for n in names]
        report += ["Omit groups: " + ", ".join(sorted(skipped(route))),
                   "Only listed connector modules and E2E stages run."]
    else:
        report += ["Selected: full matrix, no skips."]
    outputs = {"connector": connector}
    if route:
        outputs.update(source=json.dumps(route.source.split()), pipeline=json.dumps(route.pipeline.split()),
                       stages=json.dumps(route.stages), skip=json.dumps(sorted(skipped(route))))
    return outputs, report


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        key = os.environ["CONNECTOR"]
        check(json.loads(os.environ["NEEDS"]), ROUTES[key] if key else None,
              json.load(sys.stdin)["jobs"] if key else [])
    else:
        outputs, report = plan(os.environ)
        print(*report, sep="\n")
        if "GITHUB_OUTPUT" in os.environ:
            with open(os.environ["GITHUB_OUTPUT"], "a") as out:
                for key, value in outputs.items():
                    print(f"{key}={value}", file=out)
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                print(*report, sep="\n", file=summary)
