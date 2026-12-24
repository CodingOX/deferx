"""在仓库根目录用 Python 3 校验本次重放；只读 Git 对象和新档案，不依赖临时目录或 target。"""

import hashlib
import io
import re
import subprocess
import tarfile
from pathlib import Path

from defusedxml import ElementTree as ET

root = Path(__file__).resolve().parent
module = 'deferx-spring-boot-autoconfigure'
worker = module + '/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java'
test = module + '/src/test/java/io/github/codingox/deferx/internal/worker/DeferXWorkerUnitTest.java'
old = '2b43078f853fa2783de66b7dc0e58274be454611'
new = 'c56541bc81c191c0b42047c1c0a9b31b06f31263'
prior = 'docs/reviews/artifacts/2026-12-24-issue21-'
case = 'shouldWriteRetryAndReleaseOnlySlotAfterCyclicCause'


def git(*args):
    return subprocess.check_output(['git', *args])


def digest(data):
    return hashlib.sha256(data).hexdigest()


def manifest(body):
    return {p: sha for sha, p in (line.split(None, 1) for line in body.splitlines())}


def check(condition, name):
    if not condition:
        raise ValueError(name)


# 从原始补丁提取第二个文件，逐行检查上下文，不拿当前工作区的测试顶替。
patch = git('show', new + ':' + prior + 'c2-02-regression/frozen.patch').split(b'diff --git ')[2]
check((root / 'test.patch').read_bytes() == b'diff --git ' + patch, 'test.patch')
lines = git('show', old + ':' + test).splitlines(keepends=True)
out = []
pos = 0
for part in re.split(b'(?m)^@@ ', patch)[1:]:
    header, *rows = part.splitlines(keepends=True)
    start = int(header.split(b',')[0][1:]) - 1
    out.extend(lines[pos:start])
    pos = start
    for row in rows:
        if row[:1] in (b' ', b'-'):
            check(lines[pos] == row[1:], 'patch context')
            pos += 1
        if row[:1] in (b' ', b'+'):
            out.append(row[1:])
unit = b''.join(out + lines[pos:])
historical = manifest(git('show', new + ':' + prior + 'c2-01-red2/source.sha256').decode())
check(digest(unit) == historical[test], 'unit identity')
check(digest(git('show', old + ':' + worker)) != historical[worker], 'historical mismatch')

compiled = []
inputs = []
for phase, rev, rc in [('red', old, 1), ('green', new, 0)]:
    d = root / phase
    raw = git('archive', rev, '--', 'pom.xml', '*/pom.xml', 'deferx-core/src/main', module + '/src/main')
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        expected = {}
        for member in archive:
            if member.isfile():
                stream = archive.extractfile(member)
                if stream is None:
                    raise ValueError(member.name)
                with stream:
                    expected[member.name] = digest(stream.read())
    expected[test] = digest(unit)
    sources = manifest((d / 'input.sha256').read_text())
    inputs.append(sources)
    check(expected == sources and len(sources) == 42, phase + ' source tree')
    for stage in ['before', 'after']:
        actual = (d / (stage + '.txt')).read_text().splitlines()
        check(sorted(actual) == sorted(k + ': OK' for k in sources), stage)
    run = (d / 'run.txt').read_text().splitlines()
    check(run[0] == 'production=' + rev and 'exit=' + str(rc) in run, phase + ' run')
    check(sum('-Dtest=DeferXWorkerUnitTest#' + case in line for line in run) == 1, 'selector')
    check('BUILD ' + ('FAILURE' if rc else 'SUCCESS') in (d / 'maven.txt').read_text(), 'Maven')
    report, = d.glob('TEST-*.xml')
    suite = ET.parse(report, forbid_dtd=True).getroot()
    if suite is None:
        raise ValueError('empty Surefire report')
    counts = [int(suite.attrib[k]) for k in ('tests', 'failures', 'errors', 'skipped')]
    check(counts == [1, rc, 0, 0], phase + ' counts')
    item, = suite.findall('testcase')
    check(item.get('name') == case, 'method')
    if rc:
        failure, = item.findall('failure')
        check('环形 cause 应按普通失败写回 PENDING' in failure.attrib['message'], 'assertion')
        check('DeferXWorkerUnitTest.java:670' in (failure.text or ''), 'failure location')
    else:
        check(not any(item.find(k) is not None for k in ['failure', 'error', 'skipped']), 'green')
    compiled.append(manifest((d / 'compiled.sha256').read_text()))
    print(phase, rev[:7], sources[worker][:12], sources[test][:12], counts)
check([k for k in inputs[0] if inputs[0][k] != inputs[1][k]] == [worker], 'only Worker changed')
check(len(compiled[0]) == 2 and compiled[0].keys() == compiled[1].keys(), 'class paths')
check([p.split('/')[-1] for p in compiled[0] if compiled[0][p] != compiled[1][p]] == ['DeferXWorker.class'], 'compiled diff')
print('OK: same test source and class, different Worker; isolated replay only')
