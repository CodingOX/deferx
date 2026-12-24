#!/usr/bin/env bash
# 从仓库根目录运行；先按 ../2026-12-24-issue22-c2-06-green/run.txt 构建 JDK 17 产物。
# XML classpath 是原机器的绝对路径，迁机时以本机重跑的同名单测 XML 为准。
set -eo pipefail
a="$(dirname "$0")"
cp=$(python3 - <<'PY'
import xml.etree.ElementTree as E, pathlib, os
s=E.parse(pathlib.Path('deferx-spring-boot-autoconfigure/target/surefire-reports/TEST-io.github.codingox.deferx.internal.worker.DeferXWorkerUnitTest.xml')).find("properties/property[@name='java.class.path']").get('value')
print(':'.join(p for p in s.split(':') if os.path.exists(p)))
PY
)
"$(/usr/libexec/java_home -v 17)/bin/jshell" --feedback silent --class-path "$cp" "$a/precision.jsh" 2>&1
