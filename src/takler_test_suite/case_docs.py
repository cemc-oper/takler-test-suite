"""Build scenario reference pages from the catalog, docstrings, and case READMEs."""

import ast
import re
from pathlib import Path

from .harness.catalog import load_catalog
from .paths import ROOT

AREA_LABELS = {
    "definition": "定义与参数",
    "scheduling": "调度",
    "execution": "部署与执行",
    "operations": "操作、查询与展示",
    "service": "服务与客户端配置",
    "security": "安全",
    "recovery": "恢复",
    "capacity": "容量与监控",
}
ROLE_LABELS = {
    "developer": "开发者",
    "operator": "操作员",
    "administrator": "管理员",
}
REQUIRED_SECTIONS = ("前置条件", "关键证据")
COMPLEX_SECTIONS = ("场景步骤", "排查与限制")
RESERVED_SECTIONS = {"验证目标与通过判据", "运行"}


class CaseDocumentationError(ValueError):
    """A case document is missing or does not follow the shared contract."""


def _docstring(case):
    if case.entry is None:
        raise CaseDocumentationError(f"{case.id}: executable case has no entry")
    try:
        source = ast.parse(case.entry.read_bytes(), filename=str(case.entry))
    except (OSError, SyntaxError) as exc:
        raise CaseDocumentationError(
            f"{case.id}: cannot read docstring: {exc}"
        ) from exc
    text = ast.get_docstring(source)
    if not text or not text.splitlines()[0].startswith(case.id):
        raise CaseDocumentationError(
            f"{case.id}: docstring must start with its case ID"
        )
    body = "\n".join(text.splitlines()[1:]).strip()
    if not body:
        raise CaseDocumentationError(
            f"{case.id}: docstring needs intent and pass criteria"
        )
    return body


def parse_readme_text(text, case_id, difficulty, source="README.md"):
    """Parse case-specific sections; the generator owns metadata and run commands."""
    lines = text.splitlines()
    if not lines or re.match(rf"^# {re.escape(case_id)}(?:\s|$)", lines[0]) is None:
        raise CaseDocumentationError(
            f"{source}: first heading must start with # {case_id}"
        )
    sections = {}
    current = None
    for line in lines[1:]:
        match = re.match(r"^##\s+(.+?)\s*$", line)
        if match:
            current = match.group(1)
            if current in sections:
                raise CaseDocumentationError(f"{source}: duplicate section {current}")
            if current in RESERVED_SECTIONS:
                raise CaseDocumentationError(
                    f"{source}: {current} is generated automatically"
                )
            sections[current] = []
        elif current is None:
            if line.strip():
                raise CaseDocumentationError(
                    f"{source}: content must be inside a ## section"
                )
        else:
            sections[current].append(line)
    sections = {name: "\n".join(lines).strip() for name, lines in sections.items()}
    required = list(REQUIRED_SECTIONS)
    if difficulty in {"L3", "L4"}:
        required.extend(COMPLEX_SECTIONS)
    for name in required:
        if not sections.get(name):
            raise CaseDocumentationError(f"{source}: missing or empty ## {name}")
    return sections


def _readme(case, root):
    path = case.entry.with_name("README.md")
    if not path.is_file():
        raise CaseDocumentationError(
            f"{case.id}: missing case README: {path.relative_to(root)}"
        )
    return parse_readme_text(
        path.read_text(), case.id, case.difficulty, str(path.relative_to(root))
    )


def run_command(case):
    command = "uv run"
    if "takflow" in case.capabilities:
        command += " --group workflow"
    if "orvix_local" in case.capabilities:
        command = f"SCENARIO_ORVIX_BIN=/absolute/path/to/orvix {command}"
    return f"{command} run.py run {case.id} --profile {case.profiles[0]}"


def load_case_documentation(root=ROOT):
    root = Path(root).resolve()
    cases = load_catalog(root / "catalog.toml")
    documented = {}
    for case_id, case in cases.items():
        if case.status != "executable":
            continue
        documented[case_id] = {
            "case": case,
            "docstring": _docstring(case),
            "sections": _readme(case, root),
        }
    return cases, documented


def _render_case(item):
    case = item["case"]
    sections = item["sections"]
    roles = "、".join(ROLE_LABELS[role] for role in case.roles)
    lines = [
        f"# {case.id} {case.title}",
        "",
        "| 元数据 | 值 |",
        "| --- | --- |",
        f"| 分类 | `{case.area}/{case.category}` |",
        f"| 形态 | `{case.kind}` |",
        f"| 难度 | `{case.difficulty}` |",
        f"| 适用角色 | {roles} |",
        f"| Profile | `{case.profiles[0]}` |",
        f"| 能力 | {', '.join(f'`{value}`' for value in case.capabilities)} |",
        "",
        "## 验证目标与通过判据",
        "",
        item["docstring"],
        "",
    ]
    ordered = ["前置条件"]
    ordered.extend(name for name in ("场景步骤",) if name in sections)
    ordered.append("关键证据")
    ordered.extend(name for name in ("排查与限制",) if name in sections)
    ordered.extend(name for name in sections if name not in ordered)
    for name in ordered:
        lines.extend([f"## {name}", "", sections[name], ""])
        if name == "前置条件":
            lines.extend(
                [
                    "## 运行",
                    "",
                    "在套件仓库根目录执行：",
                    "",
                    "```bash",
                    run_command(case),
                    "```",
                    "",
                    "客户端和传输变体见[命令行与退出码](../../cli.md#客户端与传输组合)。",
                    "",
                ]
            )
    lines.extend(
        [
            "通用结果字段、退出码和清理要求见[运行报告与证据](../../reports.md)。",
            "",
        ]
    )
    return "\n".join(lines)


def _summary(docstring):
    for line in docstring.splitlines():
        if line.strip():
            return line.strip().replace("|", "\\|")
    return ""


def _render_table(selected, documented, link_prefix):
    lines = [
        "| 用例 | 验证内容 | 难度 | Profile |",
        "| --- | --- | --- | --- |",
    ]
    for case in selected:
        if case.id in documented:
            name = f"[{case.id}]({link_prefix}{case.id.lower()}.md)"
            summary = _summary(documented[case.id]["docstring"])
        else:
            name = case.id
            summary = f"{case.title}（状态：`{case.status}`）"
        lines.append(
            f"| {name} | {summary} | `{case.difficulty}` | `{case.profiles[0]}` |"
        )
    return lines


def _render_index(cases, documented):
    executable = sum(case.status == "executable" for case in cases.values())
    lines = [
        f"当前 catalog 登记 {len(cases)} 个用例，其中 {executable} 个可执行用例均有独立参考页。",
        "元数据来自 `catalog.toml`，目标与判据来自用例 docstring，详细说明来自同目录 README。",
        "",
    ]
    for area, label in AREA_LABELS.items():
        selected = [case for case in cases.values() if case.area == area]
        if not selected:
            continue
        lines.extend([f"## {label}", ""])
        lines.extend(_render_table(selected, documented, "_generated/cases/"))
        lines.append("")
    return "\n".join(lines)


def _render_category(area, label, cases, documented):
    selected = [case for case in cases.values() if case.area == area]
    executable = [case for case in selected if case.id in documented]
    lines = [
        f"# {label}",
        "",
        f"本分类登记 {len(selected)} 个用例，其中 {len(executable)} 个可执行用例具有独立参考页。",
        "",
    ]
    lines.extend(_render_table(selected, documented, "../cases/"))
    if executable:
        lines.extend(
            [
                "",
                "```{toctree}",
                ":maxdepth: 1",
                ":hidden:",
                "",
            ]
        )
        lines.extend(f"../cases/{case.id.lower()}" for case in executable)
        lines.extend(["```", ""])
    return "\n".join(lines)


def _write_if_changed(path, content):
    if path.is_file() and path.read_text() == content:
        return
    path.write_text(content)


def generate_case_docs(root=ROOT, output=None):
    """Generate deterministic Markdown sources and return the executable case count."""
    root = Path(root).resolve()
    output = root / "docs" / "source" / "_generated" if output is None else Path(output)
    cases, documented = load_case_documentation(root)
    case_output = output / "cases"
    case_output.mkdir(parents=True, exist_ok=True)
    expected = {f"{case_id.lower()}.md" for case_id in documented}
    for path in case_output.glob("*.md"):
        if (
            re.fullmatch(r"[a-z]{3}-[0-9]{3}\.md", path.name)
            and path.name not in expected
        ):
            path.unlink()
    for case_id, item in documented.items():
        _write_if_changed(case_output / f"{case_id.lower()}.md", _render_case(item))
    _write_if_changed(output / "coverage-body.md", _render_index(cases, documented))

    category_output = output / "categories"
    category_output.mkdir(parents=True, exist_ok=True)
    populated_areas = [
        (area, label)
        for area, label in AREA_LABELS.items()
        if any(case.area == area for case in cases.values())
    ]
    expected_categories = {f"{area}.md" for area, _ in populated_areas}
    for path in category_output.glob("*.md"):
        if (
            re.fullmatch(r"[a-z]+\.md", path.name)
            and path.name not in expected_categories
        ):
            path.unlink()
    for area, label in populated_areas:
        _write_if_changed(
            category_output / f"{area}.md",
            _render_category(area, label, cases, documented),
        )
    return len(documented)
