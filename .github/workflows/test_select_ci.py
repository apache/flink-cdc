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

import ast
import itertools
import json
import re
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import select_ci as ci


def change(name, file="FooITCase.java"):
    scope = "main" if name.startswith("main:") else "test"
    name = name.split("main:")[-1]
    connector = name.split(":")[-1]
    module = ci.PIPELINE + connector if ":" in name else ci.ROOT + f"flink-connector-{name}-cdc"
    return (f":100644 100644 abc def M\0{module}/"
            f"src/{scope}/java/org/apache/flink/cdc/connectors/{connector}/{file}\0")


class SelectionTest(unittest.TestCase):
    def test_paths(self):
        for name in ci.ROUTES:
            self.assertEqual(ci.classify(change(name) + change(name, "source/FooTestBase.java"))[0], name)
        pg = change("postgres")
        for diff in ["", pg[:-1], pg.replace(" M", " A"), pg.replace(" M", " D"),
                     pg.replace(" M", " R100"), pg.replace("100644", "120000"),
                     pg.replace("/test/", "/resources/"), pg + change("mysql"),
                     pg + change("postgres", "testutils/UniqueDatabase.java"),
                     pg.replace("java/org", "resources/org"), pg + ":100644 100644 a b M\0pom.xml\0",
                     pg + change("pipeline:postgres"), change("pipeline:kafka", "sink/KafkaUtil.java"),
                     change("pipeline:sqlserver"), change("pipeline:values"), change("pipeline:hudi"),
                     change("sqlserver"), change("unknown")]:
            with self.subTest(diff=diff):
                self.assertFalse(ci.classify(diff)[0])

    def test_dependencies(self):
        for name in ci.ROUTES:
            self.assertTrue(ci.dependencies_known(name), name)

    def test_fallback(self):
        env = dict(GITHUB_EVENT_NAME="pull_request", BASE="a" * 40, HEAD_SHA="b" * 40)
        for replies in [OSError(), subprocess.CalledProcessError(1, "git"), ["true"],
                        ["false", "a\nb"], ["false", ""], ["false", "a", ""]]:
            with patch.object(ci, "git", side_effect=replies):
                self.assertFalse(ci.select(env)[0])
        for override in [dict(BASE=""), dict(FULL="true"), dict(GITHUB_EVENT_NAME="push"),
                         dict(GITHUB_EVENT_NAME="schedule"), dict(GITHUB_EVENT_NAME="workflow_dispatch")]:
            self.assertFalse(ci.select({**env, **override})[0])

    def test_automatic_and_mixed(self):
        for name in ("mysql", "mongodb", "postgres", "pipeline:kafka"):
            main = change("main:" + name, "Source.java")
            for diff in [main, main + change(name), change(name) + main]:
                with patch.object(ci, "git", side_effect=["false", "a", diff]), \
                        patch.object(ci, "dependencies_known", return_value=True):
                    env = dict(GITHUB_EVENT_NAME="pull_request", BASE="a" * 40, HEAD_SHA="b" * 40)
                    self.assertEqual(ci.plan(env)[0]["connector"], "main:" + name)
        self.assertFalse(ci.classify(change("main:mysql") + change("postgres"))[0])

    def test_reverse_dependencies(self):
        graph = ci.reverse_dependencies()
        self.assertIn((ci.SOURCE_E2E, False), graph["flink-sql-connector-postgres-cdc"])
        self.assertIn((ci.PIPELINE + "mysql", True), graph["flink-connector-mysql-cdc"])
        self.assertIn((ci.ROOT + "flink-connector-oceanbase-cdc", False),
                      graph["flink-connector-mysql-cdc"])
        with patch.object(ci, "downstream", return_value={"unmapped-consumer"}):
            self.assertFalse(ci.dependencies_known("main:mysql"))

    def test_gate(self):
        for route in [None, *ci.ROUTES.values()]:
            skipped = ci.skipped(route) if route else set()
            needs = {k: {"result": "skipped" if k in skipped else "success"} for k in ci.GROUPS}
            jobs = [dict(name=n, conclusion="success") for n in ci.cells(route)] if route else []
            ci.check(needs, route, jobs)
            for result in ["cancelled", "failure", "skipped"]:
                with self.assertRaises(SystemExit):
                    ci.check({**needs, "license_check": {"result": result}}, route, jobs)
            if route:
                with self.assertRaises(SystemExit):
                    ci.check(needs, route, jobs[:-1])
                with self.assertRaises(SystemExit):
                    ci.check(needs, route, [*jobs[:-1], dict(jobs[-1], conclusion="skipped")])
            del needs["source-ut"]
            with self.assertRaises(SystemExit):
                ci.check(needs, route, jobs)

    def test_workflow(self):
        workflow = Path(__file__).with_name("flink_cdc_ci.yml")
        jobs = json.loads(subprocess.check_output([
            "ruby", "-ryaml", "-rjson", "-e",
            'puts JSON.generate(YAML.load_file(ARGV[0])["jobs"])', str(workflow)]))
        self.assertEqual(set(jobs["ci-result"]["needs"]), ci.GROUPS)
        counts = {"": 28, "mysql": 18, "mongodb": 4, "postgres": 9, "oracle": 10, "db2": 4}
        counts.update({"pipeline:" + key: value for key, value in {
            "mysql": 15, "starrocks": 15, "paimon": 11, "postgres": 7, "oracle": 7,
            "doris": 7, "kafka": 7, "iceberg": 7, "fluss": 3, "elasticsearch": 3,
            "oceanbase": 3, "maxcompute": 3}.items()})
        counts.update({"main:" + key: value for key, value in counts.items() if key})
        counts.update({"main:postgres": 10, "main:mysql": 22, "main:pipeline:fluss": 7,
                       "main:pipeline:elasticsearch": 7, "main:pipeline:maxcompute": 7,
                       "main:pipeline:oceanbase": 7})
        self.assertEqual(set(counts), set(ci.ROUTES) | {""})
        for connector, count in counts.items():
            with patch.object(ci, "select", return_value=(connector, "")):
                outputs, _ = ci.plan({})
            names = [jobs["license_check"]["name"]]
            for key in ci.GROUPS - {"selection", "license_check"}:
                job = jobs[key]
                self.assertIn(f"'{key}'", job["if"])
                if key in json.loads(outputs.get("skip", "[]")):
                    continue

                def axis(name, default):
                    value = job["with"].get(name, default)
                    if value.startswith("$"):
                        match = re.search(r"outputs\.(\w+) \|\| '(.+)'", value)
                        value = outputs.get(match[1], match[2])
                    return ast.literal_eval(value)

                for version, module, stage in itertools.product(
                        axis("flink-versions", "['1.20.6']"), axis("modules", "[]"),
                        axis("e2e-stages", "['']")):
                    suffix = ", " + stage if stage else ""
                    names.append(f"{job['name']} / jdk11-flink-{version}, {module}{suffix}")
            self.assertEqual(len(names), count)
            if connector:
                self.assertCountEqual(names, ci.cells(ci.ROUTES[connector]))

    def test_module_mapping(self):
        script = Path(__file__).with_name("modules.py")
        modules = {"source_e2e": ci.SOURCE_E2E, "pipeline_e2e": ci.PIPELINE_E2E}
        for name, route in ci.ROUTES.items():
            for source in route.source.split():
                modules[source] = ci.ROOT + f"flink-connector-{source.split('-')[0]}-cdc"
            for pipeline in route.pipeline.split():
                modules[pipeline] = ci.PIPELINE + pipeline.split("-")[0]
        for key, module in modules.items():
            for mode in ["test", "compile"]:
                paths = subprocess.check_output(["python3", str(script), mode, key],
                                                text=True).strip().split(",")
                self.assertIn(module, paths)
                self.assertTrue(all(Path(p, "pom.xml").exists() for p in paths))
