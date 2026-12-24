"""离线核对定向用例清单、双库退避间隔和按任务重读的时间。"""

import datetime as dt
import pathlib
import re
import xml.etree.ElementTree as ET

if not __debug__:
    raise RuntimeError("请勿禁用断言")

root = pathlib.Path(__file__).resolve().parent
for name, suites, cases in [('probe', 1, 2), ('final', 20, 24), ('unit', 1, 10)]:
    a = root / name
    run = (a / 'run.txt').read_text()
    classes = {spec.split('#')[0] for spec in run.splitlines()[0].split('-Dtest=')[1].split(',')}
    assert 'exit=0' in run.splitlines(), name
    xmls = sorted(a.glob('TEST-*.xml'))
    if name == 'final':
        # container-test 只允许 container 标签。命令中点了单测，但本轮并未执行，必须另核 unit。
        classes.remove('DeferXWorkerUnitTest')
    assert len(xmls) == suites == len(classes)
    results = []
    for f in xmls:
        # 仅解析本次归档的 Surefire UTF-8 报告，拒绝 DTD 和实体声明。
        raw = f.read_text(encoding='utf-8')
        if '<!DOCTYPE' in raw or '<!ENTITY' in raw:
            raise ValueError(f.name)
        tree = ET.XML(raw)
        suite = tree.attrib['name']
        classes.remove(suite.split('.')[-1])
        assert f.name == 'TEST-' + suite + '.xml'
        assert all(tree.get(k) == '0' for k in ('errors', 'failures', 'skipped')), f
        tests = tree.findall('testcase')
        assert len(tests) == int(tree.attrib['tests'])
        for t in tests:
            assert not any(t.find(tag) is not None for tag in ('failure', 'error', 'skipped'))
            assert t.attrib['classname'] == suite
            results.append((suite, t.attrib['name']))
            if not suite.endswith('.C2ReplicaSwitchContainerTest'):
                continue
            log = (t.findtext('system-out') or '').splitlines()
            missing = 'RouteRemoval' in t.attrib['name']
            prefix = ('[C2 无路由恢复]', '[C2 无路由领取]') if missing else ('[C2-02 5→1]',)
            rows = [entry for entry in log if entry.startswith(prefix)]
            rereads = [entry for entry in log if entry.startswith('[C2 已切回 60s]')]
            assert len(rows) == 2 and len(rereads) == 2
            if missing:
                assert {entry.split(']')[0] for entry in rows} == {'[C2 无路由领取', '[C2 无路由恢复'}
            else:
                assert len([entry for entry in log if entry.startswith('[C2 1→5 过期]') and
                            'status=4, attempts=1, maxAttempts=1' in entry and 'lastError=LEASE:expired' in entry]) == 1
            if missing:
                for marker, path in (('[C2 无路由过期预置]', '恢复'), ('[C2 无路由已领取]', '领取')):
                    before = [entry for entry in log if entry.startswith(marker)]
                    assert len(before) == 1
                    prior = before[0]
                    assert 'status=1, attempts=1, maxAttempts=5' in prior
                    assert 'claimToken=null' not in prior and 'lastError=null' in prior
                    expected_id = re.findall(r'[0-9a-f-]{36}', prior)[0]
                    assert any(expected_id in entry and entry.startswith('[C2 无路由' + path + ']') for entry in rows)
            for line in rows:
                uid = re.findall(r'[0-9a-f-]{36}', line)[0]
                updated, execute = re.findall(r'(?:updatedAt|executeAt)=([^,]+)', line)[-2:]
                delta = dt.datetime.fromisoformat(execute.rstrip('Z')) - dt.datetime.fromisoformat(updated.rstrip('Z'))
                assert delta.total_seconds() == (10 if missing else 20)
                assert 'status=0, attempts=1, maxAttempts=5' in line
                assert 'claimToken=null' in line
                if missing:
                    assert 'lastError=ROUTE:missing' in line
                matches = [entry for entry in rereads if uid in entry]
                assert matches and all('executeAt=' + execute + ',' in entry for entry in matches)
                print(name, t.attrib['name'][:8], uid, updated, execute, delta, len(matches))
    assert not classes and len(set(results)) == len(results) == cases
    assert 'BUILD SUCCESS' in (a / 'summary.txt').read_text()
    if name == 'unit':
        assert sum(s.endswith('.DeferXWorkerUnitTest') for s, _ in results) == 10
    if name == 'final':
        assert sum(s.endswith('.C2ReplicaSwitchContainerTest') for s, _ in results) == 4
        assert sum('OrdinaryFailureThenSuccess' in s for s, _ in results) == 2
    print(name, len(xmls), 'XML', cases, 'tests', 'OK')
