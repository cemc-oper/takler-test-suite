import re

import pytest

from takler_test_suite.case_docs import (
    AREA_LABELS,
    CaseDocumentationError,
    generate_case_docs,
    load_case_documentation,
    parse_readme_text,
)
from takler_test_suite.paths import ROOT


def test_every_executable_case_has_complete_reference_documentation():
    cases, documented = load_case_documentation(ROOT)
    executable = {
        case_id for case_id, case in cases.items() if case.status == "executable"
    }
    assert set(documented) == executable
    assert len(documented) == 43
    for case_id, item in documented.items():
        assert item["docstring"]
        assert item["sections"]["前置条件"]
        assert item["sections"]["关键证据"]
        if item["case"].difficulty in {"L3", "L4"}:
            assert item["sections"]["场景步骤"], case_id
            assert item["sections"]["排查与限制"], case_id


def test_generated_case_sources_are_complete_and_deterministic(tmp_path):
    first = generate_case_docs(ROOT, tmp_path / "first")
    second = generate_case_docs(ROOT, tmp_path / "second")
    assert first == second == 43
    first_files = sorted((tmp_path / "first").rglob("*.md"))
    second_files = sorted((tmp_path / "second").rglob("*.md"))
    assert [path.relative_to(tmp_path / "first") for path in first_files] == [
        path.relative_to(tmp_path / "second") for path in second_files
    ]
    for left, right in zip(first_files, second_files):
        assert left.read_bytes() == right.read_bytes()
    page = (tmp_path / "first" / "cases" / "exe-002.md").read_text()
    assert "SCENARIO_ORVIX_BIN=/absolute/path/to/orvix" in page
    assert all(
        heading in page
        for heading in (
            "## 验证目标与通过判据",
            "## 前置条件",
            "## 运行",
            "## 场景步骤",
            "## 关键证据",
            "## 排查与限制",
        )
    )
    for page in (tmp_path / "first" / "cases").glob("*.md"):
        text = page.read_text()
        assert all(
            heading in text
            for heading in (
                "## 验证目标与通过判据",
                "## 前置条件",
                "## 运行",
                "## 关键证据",
            )
        ), page.name
        assert "run.py run " in text, page.name
    index = (tmp_path / "first" / "coverage-body.md").read_text()
    assert index.count("](_generated/cases/") == 43


def test_generated_category_indexes_group_every_case_once(tmp_path):
    generate_case_docs(ROOT, tmp_path)
    cases, documented = load_case_documentation(ROOT)
    category_pages = {
        path.stem: path for path in (tmp_path / "categories").glob("*.md")
    }
    assert set(category_pages) == set(AREA_LABELS)
    linked_cases = []
    for area in AREA_LABELS:
        selected = [case for case in cases.values() if case.area == area]
        text = category_pages[area].read_text()
        assert text.startswith(f"# {AREA_LABELS[area]}\n")
        assert text.count("](../cases/") == len(selected)
        toctree = text.split("```{toctree}\n", 1)[1]
        entries = [
            line for line in toctree.splitlines() if line.startswith("../cases/")
        ]
        assert entries == [f"../cases/{case.id.lower()}" for case in selected]
        linked_cases.extend(entries)
    assert len(linked_cases) == len(documented) == 43
    assert len(set(linked_cases)) == 43


@pytest.mark.parametrize(
    ("difficulty", "missing"),
    [("L1", "关键证据"), ("L3", "场景步骤"), ("L4", "排查与限制")],
)
def test_readme_contract_rejects_missing_sections(difficulty, missing):
    text = """# TST-001 Example

## 前置条件

None.

## 场景步骤

Steps.

## 关键证据

Evidence.

## 排查与限制

Limits.
"""
    text = re.sub(rf"## {missing}\n\n.*?\n", "", text, count=1)
    with pytest.raises(CaseDocumentationError, match=missing):
        parse_readme_text(text, "TST-001", difficulty)
