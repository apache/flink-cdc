#!/usr/bin/env python3

import ast
import itertools
import json
import os
import re
import subprocess
import sys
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


def git(*args):
    return subprocess.check_output(['git', *args]).decode()


def changed_connectors():
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    pr = event['pull_request']
    if any(label['name'] == 'ci:full' for label in pr['labels']):
        raise ValueError('ci:full requested')
    base, head = pr['base']['sha'], pr['head']['sha']
    if git('rev-parse', '--is-shallow-repository').strip() != 'false':
        raise ValueError('shallow checkout')
    ancestor, = git('merge-base', '--all', base, head).splitlines()
    diff = git('diff', '--raw', '-z', '--no-renames', ancestor, head).split('\0')
    if diff.pop() or not diff or len(diff) % 2:
        raise ValueError('empty or incomplete diff')
    changed = set()
    for meta, path in zip(diff[::2], diff[1::2]):
        module, _, source = path.partition('/src/')
        if (not re.fullmatch(r':100644 100644 \w+ \w+ M', meta)
                or not re.fullmatch(r'(main|test)/java/[\w/]+\.java', source)
                or module not in ALL_MODULES or module in MODULES_CORE
                or not module.startswith('flink-cdc-connect/')):
            raise ValueError('shared or unsupported changes')
        changed.add(module)
    return changed


def downstream(changed, flags):
    # A standalone reporting goal obtains the selected reactor without running
    # the validate lifecycle (including Spotless and Checkstyle).
    # Include a leaf E2E module so even a standalone connector must produce a
    # numbered build order. Never infer a single project from missing output.
    projects = changed.union(MODULES_SOURCE_E2E)
    log = subprocess.check_output([
        'mvn', '-B', '--no-snapshot-updates', *flags, '-pl', ','.join(sorted(projects)), '-amd',
        'org.apache.maven.plugins:maven-help-plugin:3.1.0:evaluate', '-Dexpression=project.artifactId'
    ], timeout=120, text=True)
    names = re.findall(r'^\[INFO\] (\S+) +\[(?:jar|pom)\]$', log, re.M)
    count = re.search(r'^\[INFO\] Building .* \[1/(\d+)\]$', log, re.M)
    affected = {m for m in ALL_MODULES if Path(m).name in names}
    if (not count or len(affected) != int(count[1]) or len(names) != len(affected)
            or not projects <= affected or '[INFO] BUILD SUCCESS' not in log.splitlines()):
        raise ValueError('unrecognized Maven reactor')
    return affected.difference(MODULES_SOURCE_E2E)


def select(requested, flags):
    if os.getenv('GITHUB_EVENT_NAME') != 'pull_request' or requested in ('core', 'pipeline_e2e', 'source_e2e'):
        return requested
    try:
        changed = changed_connectors()
        affected = downstream(changed, flags)
        print(f'Changed: {sorted(changed)}. Reactor excluding Source E2E: {sorted(affected)}', file=sys.stderr)
        return ', '.join(a for a in requested.split(', ') if affected.intersection(modules(a))) or 'SKIP'
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f'Keeping the full group: {error}', file=sys.stderr)
        return requested


def expected_jobs():
    # Read both the caller's actual axes and the reusable workflow defaults.
    workflows = subprocess.check_output([
        'ruby', '-ryaml', '-rjson', '-e', 'puts JSON.generate(ARGV.map { |p| YAML.load_file(p) })',
        '.github/workflows/flink_cdc_ci.yml', '.github/workflows/flink_cdc_base.yml'
    ])
    caller, base = json.loads(workflows)
    defaults = (base.get('on') or base['true'])['workflow_call']['inputs']
    groups = caller['jobs']
    results = json.loads(os.environ['NEEDS'])
    if set(results) != groups.keys() - {'ci-result'} or any(v['result'] != 'success' for v in results.values()):
        raise SystemExit('Missing or unsuccessful job group')
    yield groups['license_check']['name'], 'Run license check'
    for key in results.keys() - {'license_check'}:
        job = groups[key]
        axes = [ast.literal_eval(job['with'].get(k, defaults[k].get('default')))
                for k in ('java-versions', 'flink-versions', 'modules', 'e2e-stages')]
        if not all(axes):
            raise SystemExit(f'Empty matrix for {key}')
        for java, flink, module, stage in itertools.product(*axes):
            suffix = f', {stage}' if stage else ''
            yield f"{job['name']} / jdk{java}-flink-{flink}, {module}{suffix}", 'Compile and test'


def check(pages):
    jobs = [job for page in pages for job in page['jobs']]
    if not pages or any(page['total_count'] != len(jobs) for page in pages):
        raise SystemExit('Incomplete Actions job list')
    if len({job['id'] for job in jobs}) != len(jobs):
        raise SystemExit('Duplicate Actions job ID')
    latest = {}
    for job in jobs:
        if job['head_sha'] != os.environ['HEAD_SHA'] or str(job['run_id']) != os.environ['GITHUB_RUN_ID']:
            raise SystemExit('Unexpected run or revision')
        name, attempt = job['name'], job['run_attempt']
        if name not in latest or attempt > latest[name][0]:
            latest[name] = (attempt, [job])
        elif attempt == latest[name][0]:
            latest[name][1].append(job)
    for name, step in expected_jobs():
        matches = latest.get(name, (0, []))[1]
        if len(matches) != 1 or matches[0]['conclusion'] != 'success' or not any(
                s['name'] == step and s['conclusion'] == 'success' for s in matches[0]['steps']):
            raise SystemExit(f'Missing, ambiguous or unsuccessful job: {name}')


def main():
    if sys.argv[1:] == ['check']:
        check(json.load(sys.stdin))
        return
    mode, requested, *flags = sys.argv[1:]
    if mode == 'select':
        selected = select(requested, flags)
        print(f'Requested: {requested}. Maven flags: {flags}. Selected: {selected}', file=sys.stderr)
        print(selected)
    elif mode in ('compile', 'test'):
        paths = set()
        for alias in requested.split(', '):
            if mode == 'compile' and alias in ('source_e2e', 'pipeline_e2e'):
                paths.update(ALL_MODULES)
            else:
                paths.update(modules(alias))
        print(','.join(sorted(paths)))
    else:
        raise ValueError(mode)


if __name__ == '__main__':
    main()
