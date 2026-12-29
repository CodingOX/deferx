#!/usr/bin/env python3
"""生成 GitHub Release Notes（方案 A：CHANGELOG 摘要 + 按类型分组的提交附录）。

零外部依赖，仅使用 Python 标准库：
1. 从 CHANGELOG.md 提取目标版本的变更摘要，过滤内部发布检查清单与顶部过程备注，
   并将站内相对链接改写为指向目标 Tag 的 GitHub 绝对链接；
2. 基于 git 历史确定对比基线 Tag（正式版优先对比上一个正式版，否则回退至最近前置 Tag），
   按 Conventional Commits 规则将提交分类；
3. CHANGELOG 命中时将提交清单放入可折叠 <details> 区块，未命中时自动展开兜底。
"""

from __future__ import annotations

import argparse
import pathlib
import re
import subprocess
import sys
from collections import OrderedDict
from dataclasses import dataclass

# 与 .github/workflows/release.yml 保持一致的预发布版本判定规则
PRERELEASE_RE = re.compile(
    r"-([Aa][Ll][Pp][Hh][Aa]|[Bb][Ee][Tt][Aa]|[Rr][Cc]|[Mm])[0-9A-Za-z.-]*$"
)

SEMVER_TAG_RE = re.compile(
    r"^v(?P<major>\d+)\.(?P<minor>\d+)\.(?P<patch>\d+)(?:-(?P<pre>[0-9A-Za-z.-]+))?$"
)

CONVENTIONAL_COMMIT_RE = re.compile(
    r"^(?P<type>[a-zA-Z]+)(?:\((?P<scope>[^)]+)\))?(?P<breaking>!)?:\s*(?P<desc>.+)$"
)

# 匹配标准 Markdown 链接 [label](target)，忽略图片 ![alt](src)
MARKDOWN_LINK_RE = re.compile(r"(?<!!)\[([^\]]+)\]\(([^)\s]+)\)")

# 内部维护小节标题前缀（不面向 GitHub Release 读者展示）
EXCLUDED_SUBSECTION_PREFIXES = (
    "发布检查清单",
    "Release Checklist",
)

# 提交分类顺序与展示名称
CATEGORY_ORDER: list[tuple[str, str]] = [
    ("feat", "✨ 新特性"),
    ("fix", "🐛 问题修复"),
    ("perf", "⚡ 性能优化"),
    ("refactor", "♻️ 重构与优化"),
    ("docs", "📝 文档与规范"),
    ("test", "🧪 测试与验证"),
    ("eng", "🔧 构建与工程"),
    ("other", "📌 其他变更"),
]

COMMIT_TYPE_TO_CATEGORY: dict[str, str] = {
    "feat": "feat",
    "fix": "fix",
    "perf": "perf",
    "refactor": "refactor",
    "docs": "docs",
    "test": "test",
    "ci": "eng",
    "build": "eng",
    "chore": "eng",
    "style": "eng",
}


@dataclass(frozen=True)
class CommitEntry:
    sha: str
    subject: str


def is_prerelease_version(version: str) -> bool:
    """判断版本号（不含前导 v）是否为预发布版本。"""
    return PRERELEASE_RE.search(version) is not None


def parse_semver_key(tag: str) -> tuple[int, int, int, int, tuple[tuple[int, int | str], ...]] | None:
    """将 vX.Y.Z[-pre] 转换为可比较的 SemVer 排序键。

    正式版（is_stable=1）高于同主次补丁号的预发布版（is_stable=0）。
    """
    match = SEMVER_TAG_RE.match(tag)
    if not match:
        return None
    major = int(match.group("major"))
    minor = int(match.group("minor"))
    patch = int(match.group("patch"))
    pre = match.group("pre")
    if pre is None:
        return (major, minor, patch, 1, ())
    parts: list[tuple[int, int | str]] = []
    for token in re.split(r"[.-]", pre):
        # 拆分字母与数字段（如 RC1 -> ("rc", 1)），避免 RC10 排在 RC2 前面
        for piece in re.findall(r"\d+|[A-Za-z]+", token):
            if piece.isdigit():
                parts.append((0, int(piece)))
            else:
                parts.append((1, piece.lower()))
    return (major, minor, patch, 0, tuple(parts))


def select_previous_tag(current_tag: str, merged_tags: list[str]) -> str | None:
    """从当前 Tag 的祖先 Tag 列表中挑选对比基线 Tag。

    规则：
    - 仅考虑严格低于当前 SemVer 的祖先 Tag；
    - 当前为正式版时，优先选择最近的正式版 Tag；若尚无历史正式版，则回退至最近预发布 Tag；
    - 当前为预发布版时，直接选择最近的前置 Tag。
    """
    current_key = parse_semver_key(current_tag)
    candidates: list[tuple[tuple[int, int, int, int, tuple[tuple[int, int | str], ...]], str]] = []
    for tag in merged_tags:
        if tag == current_tag:
            continue
        key = parse_semver_key(tag)
        if key is None:
            continue
        if current_key is not None and key >= current_key:
            continue
        candidates.append((key, tag))

    if not candidates:
        return None

    candidates.sort(key=lambda item: item[0], reverse=True)
    current_version = current_tag.lstrip("v")
    if not is_prerelease_version(current_version):
        for _, tag in candidates:
            if not is_prerelease_version(tag.lstrip("v")):
                return tag
    return candidates[0][1]


def rewrite_relative_links(markdown: str, repo: str, ref: str) -> str:
    """将 Markdown 中的仓内相对路径链接转换为 GitHub 绝对链接，避免在 Release 页 404。"""

    def replace_match(match: re.Match[str]) -> str:
        label = match.group(1)
        target = match.group(2)
        if target.startswith(("http://", "https://", "mailto:", "#")):
            return match.group(0)
        normalized = target.lstrip("./")
        if not normalized:
            return match.group(0)
        return f"[{label}](https://github.com/{repo}/blob/{ref}/{normalized})"

    return MARKDOWN_LINK_RE.sub(replace_match, markdown)


def extract_changelog_section(
    changelog_text: str, version: str, repo: str, tag: str
) -> str | None:
    """从 CHANGELOG.md 提取指定版本面向用户的变更摘要。"""
    heading_re = re.compile(rf"^##\s+\[?{re.escape(version)}\]?(?:\s|$)")
    lines = changelog_text.splitlines()

    start_idx: int | None = None
    for idx, line in enumerate(lines):
        if heading_re.match(line.strip()):
            start_idx = idx + 1
            break

    if start_idx is None:
        return None

    section_lines: list[str] = []
    for line in lines[start_idx:]:
        if line.startswith("## "):
            break
        section_lines.append(line)

    # 跳过紧跟版本标题的顶部 blockquote（仓库内部状态、autoPublish 等发版过程说明）
    body_lines: list[str] = []
    in_leading_meta = True
    for line in section_lines:
        stripped = line.strip()
        if in_leading_meta:
            if not stripped or stripped.startswith(">"):
                continue
            in_leading_meta = False
        body_lines.append(line)

    # 过滤掉内部维护小节（如“发布检查清单”）
    filtered_lines: list[str] = []
    skipping_subsection = False
    for line in body_lines:
        if line.startswith("### "):
            title = line[4:].strip()
            skipping_subsection = any(
                title.startswith(prefix) for prefix in EXCLUDED_SUBSECTION_PREFIXES
            )
            if skipping_subsection:
                continue
        if not skipping_subsection:
            filtered_lines.append(line)

    content = "\n".join(filtered_lines).strip()
    if not content:
        return None

    # 压缩超过两行的连续空行
    content = re.sub(r"\n{3,}", "\n\n", content)
    return rewrite_relative_links(content, repo=repo, ref=tag)


def group_commits(commits: list[CommitEntry]) -> OrderedDict[str, list[tuple[str | None, bool, str, str]]]:
    """按 Conventional Commits 规则分组提交记录。"""
    grouped: OrderedDict[str, list[tuple[str | None, bool, str, str]]] = OrderedDict(
        (key, []) for key, _ in CATEGORY_ORDER
    )

    for entry in commits:
        match = CONVENTIONAL_COMMIT_RE.match(entry.subject.strip())
        if match:
            commit_type = match.group("type").lower()
            scope = match.group("scope")
            breaking = bool(match.group("breaking"))
            desc = match.group("desc").strip()
            category = COMMIT_TYPE_TO_CATEGORY.get(commit_type, "other")
            grouped[category].append((scope, breaking, desc, entry.sha))
        else:
            grouped["other"].append((None, False, entry.subject.strip(), entry.sha))

    return grouped


def format_commit_sections(commits: list[CommitEntry], repo: str) -> str:
    """将分组后的提交渲染为 Markdown 列表。"""
    if not commits:
        return ""

    grouped = group_commits(commits)
    label_map = dict(CATEGORY_ORDER)
    blocks: list[str] = []

    for key, items in grouped.items():
        if not items:
            continue
        lines = [f"### {label_map[key]}"]
        for scope, breaking, desc, sha in items:
            short_sha = sha[:7]
            commit_link = f"[`{short_sha}`](https://github.com/{repo}/commit/{sha})"
            prefix = "**[BREAKING]** " if breaking else ""
            if scope:
                lines.append(f"- {prefix}**{scope}**: {desc} ({commit_link})")
            else:
                lines.append(f"- {prefix}{desc} ({commit_link})")
        blocks.append("\n".join(lines))

    return "\n\n".join(blocks)


def render_release_notes(
    *,
    tag: str,
    repo: str,
    previous_tag: str | None,
    changelog_summary: str | None,
    commits: list[CommitEntry],
) -> str:
    """拼装最终的 GitHub Release Notes Markdown。"""
    parts: list[str] = []

    if changelog_summary:
        parts.append(changelog_summary)

    commit_markdown = format_commit_sections(commits, repo=repo)
    if commit_markdown:
        if changelog_summary:
            range_label = f"{previous_tag}...{tag}" if previous_tag else tag
            parts.append(
                "\n".join(
                    [
                        "<details>",
                        f"<summary>📋 完整提交记录（共 {len(commits)} 条，<code>{range_label}</code>）</summary>",
                        "",
                        commit_markdown,
                        "",
                        "</details>",
                    ]
                )
            )
        else:
            parts.append(commit_markdown)

    if previous_tag:
        changelog_url = f"https://github.com/{repo}/compare/{previous_tag}...{tag}"
    else:
        changelog_url = f"https://github.com/{repo}/commits/{tag}"
    parts.append(f"**Full Changelog**: {changelog_url}")

    return "\n\n".join(parts) + "\n"


def run_git(repo_dir: pathlib.Path, args: list[str]) -> str:
    """执行只读 git 命令并返回标准输出。"""
    result = subprocess.run(
        ["git", *args],
        cwd=repo_dir,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


def load_merged_tags(repo_dir: pathlib.Path, target_ref: str) -> list[str]:
    """查询目标引用可达的全部 v* 标签。"""
    output = run_git(repo_dir, ["tag", "--merged", target_ref, "--list", "v*"])
    return [line.strip() for line in output.splitlines() if line.strip()]


def load_commits(repo_dir: pathlib.Path, previous_tag: str | None, target_ref: str) -> list[CommitEntry]:
    """查询对比区间内的非合并提交。"""
    rev_range = f"{previous_tag}..{target_ref}" if previous_tag else target_ref
    output = run_git(repo_dir, ["log", "--no-merges", "--format=%H%x1f%s", rev_range])
    entries: list[CommitEntry] = []
    for line in output.splitlines():
        if "\x1f" not in line:
            continue
        sha, subject = line.split("\x1f", 1)
        entries.append(CommitEntry(sha=sha.strip(), subject=subject.strip()))
    return entries


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="生成 DeferX GitHub Release Notes")
    parser.add_argument("--tag", required=True, help="目标发布 Tag，例如 v0.1.0")
    parser.add_argument("--repo", required=True, help="GitHub 仓库名，例如 CodingOX/deferx")
    parser.add_argument(
        "--changelog",
        default="CHANGELOG.md",
        help="CHANGELOG 文件路径（默认 CHANGELOG.md）",
    )
    parser.add_argument(
        "--previous-tag",
        default=None,
        help="显式指定对比基准 Tag（省略时自动推导）",
    )
    parser.add_argument(
        "--repo-dir",
        default=".",
        help="Git 仓库根目录（默认当前目录）",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="输出文件路径（省略时打印到标准输出）",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_dir = pathlib.Path(args.repo_dir).resolve()
    tag = args.tag.strip()
    version = tag.lstrip("v")

    merged_tags = load_merged_tags(repo_dir, tag)
    previous_tag = args.previous_tag or select_previous_tag(tag, merged_tags)
    commits = load_commits(repo_dir, previous_tag, tag)

    changelog_path = pathlib.Path(args.changelog)
    if not changelog_path.is_absolute():
        changelog_path = repo_dir / changelog_path

    changelog_summary: str | None = None
    if changelog_path.is_file():
        changelog_summary = extract_changelog_section(
            changelog_path.read_text(encoding="utf-8"),
            version=version,
            repo=args.repo,
            tag=tag,
        )

    notes = render_release_notes(
        tag=tag,
        repo=args.repo,
        previous_tag=previous_tag,
        changelog_summary=changelog_summary,
        commits=commits,
    )

    if args.output:
        output_path = pathlib.Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(notes, encoding="utf-8")
    else:
        sys.stdout.write(notes)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
