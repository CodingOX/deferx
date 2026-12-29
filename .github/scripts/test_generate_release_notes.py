#!/usr/bin/env python3
"""generate_release_notes.py 单元测试。"""

from __future__ import annotations

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import generate_release_notes as grn


class GenerateReleaseNotesTest(unittest.TestCase):
    def test_select_previous_tag_for_stable_prefers_previous_stable(self) -> None:
        tags = ["v0.1.0-RC1", "v0.1.0", "v0.2.0-RC1", "v0.2.0-RC2", "v0.2.0"]
        self.assertEqual(grn.select_previous_tag("v0.2.0", tags), "v0.1.0")

    def test_select_previous_tag_for_first_stable_falls_back_to_rc(self) -> None:
        tags = ["v0.1.0-RC1", "v0.1.0"]
        self.assertEqual(grn.select_previous_tag("v0.1.0", tags), "v0.1.0-RC1")

    def test_select_previous_tag_for_prerelease_uses_latest_preceding_tag(self) -> None:
        tags = ["v0.1.0", "v0.2.0-RC1", "v0.2.0-RC2", "v0.2.0-RC10"]
        self.assertEqual(grn.select_previous_tag("v0.2.0-RC10", tags), "v0.2.0-RC2")

    def test_select_previous_tag_for_initial_release_returns_none(self) -> None:
        self.assertIsNone(grn.select_previous_tag("v0.1.0-RC1", ["v0.1.0-RC1"]))

    def test_extract_changelog_section_strips_meta_checklist_and_rewrites_links(self) -> None:
        sample = """# Changelog

## [0.1.0] - 2026-12-28

> **状态：待发布。** 内部备注。
> 第二行备注。

相对 `0.1.0-RC1` 的增量：

### Added
- **Redisson 唤醒订阅**：见 [ADR-0020](docs/adr/0020-pre-release-api-consistency.md) 与 [LICENSE](LICENSE)。
- 外部链接保持不变：[官网](https://example.com/a)。

### 发布检查清单（0.1.0，待发布）
- [ ] 不应出现在对外 Release Notes 中

## [0.1.0-RC1] - 2026-12-28
- 其他版本内容
"""
        extracted = grn.extract_changelog_section(
            sample, version="0.1.0", repo="CodingOX/deferx", tag="v0.1.0"
        )
        assert extracted is not None
        self.assertNotIn("状态：待发布", extracted)
        self.assertNotIn("发布检查清单", extracted)
        self.assertNotIn("其他版本内容", extracted)
        self.assertIn(
            "[ADR-0020](https://github.com/CodingOX/deferx/blob/v0.1.0/docs/adr/0020-pre-release-api-consistency.md)",
            extracted,
        )
        self.assertIn(
            "[LICENSE](https://github.com/CodingOX/deferx/blob/v0.1.0/LICENSE)",
            extracted,
        )
        self.assertIn("[官网](https://example.com/a)", extracted)

    def test_render_release_notes_collapses_commits_when_changelog_exists(self) -> None:
        commits = [
            grn.CommitEntry("a8c64e5123456789", "feat(redis): 适配 Redisson 唤醒订阅"),
            grn.CommitEntry("b9ef74a123456789", "fix(test): 修复竞态"),
            grn.CommitEntry("1234567890abcdef", "非规范提交说明"),
        ]
        rendered = grn.render_release_notes(
            tag="v0.1.0",
            repo="CodingOX/deferx",
            previous_tag="v0.1.0-RC1",
            changelog_summary="### Added\n- 新功能",
            commits=commits,
        )
        self.assertIn("### Added\n- 新功能", rendered)
        self.assertIn("<details>", rendered)
        self.assertIn("📋 完整提交记录（共 3 条，<code>v0.1.0-RC1...v0.1.0</code>）", rendered)
        self.assertIn("### ✨ 新特性", rendered)
        self.assertIn("- **redis**: 适配 Redisson 唤醒订阅 ([`a8c64e5`](https://github.com/CodingOX/deferx/commit/a8c64e5123456789))", rendered)
        self.assertIn("### 📌 其他变更", rendered)
        self.assertIn(
            "**Full Changelog**: https://github.com/CodingOX/deferx/compare/v0.1.0-RC1...v0.1.0",
            rendered,
        )

    def test_render_release_notes_expands_commits_when_changelog_missing(self) -> None:
        commits = [
            grn.CommitEntry("a8c64e5123456789", "feat!: 破坏性变更"),
        ]
        rendered = grn.render_release_notes(
            tag="v0.1.0-RC1",
            repo="CodingOX/deferx",
            previous_tag=None,
            changelog_summary=None,
            commits=commits,
        )
        self.assertNotIn("<details>", rendered)
        self.assertIn("- **[BREAKING]** 破坏性变更", rendered)
        self.assertIn(
            "**Full Changelog**: https://github.com/CodingOX/deferx/commits/v0.1.0-RC1",
            rendered,
        )


if __name__ == "__main__":
    unittest.main()
