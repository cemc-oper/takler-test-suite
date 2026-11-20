import importlib.util

import pytest

from takler_test_suite.paths import ROOT

SPEC = importlib.util.spec_from_file_location(
    "check_links", ROOT / "docs/check_links.py"
)
check_links = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_links)


def test_html_link_check_accepts_local_files_anchors_and_external_urls(tmp_path):
    (tmp_path / "guide").mkdir()
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets/a b.png").write_bytes(b"image")
    (tmp_path / "guide/page.html").write_text('<h2 id="part">Part</h2>')
    (tmp_path / "index.html").write_text(
        """
        <a id="local" href="guide/page.html#part">Guide</a>
        <a href="#local">Top</a>
        <img src="assets/a%20b.png">
        <a href="https://example.invalid/missing#fragment">External</a>
        <a href="mailto:docs@example.invalid">Mail</a>
        """
    )
    assert check_links.check_html_links(tmp_path) == []


@pytest.mark.parametrize(
    ("reference", "message"),
    [
        ("missing.html", "missing local target"),
        ("page.html#absent", "missing fragment"),
        ("../outside.html", "escapes build directory"),
    ],
)
def test_html_link_check_rejects_broken_local_references(tmp_path, reference, message):
    (tmp_path / "page.html").write_text('<h2 id="present">Present</h2>')
    (tmp_path / "index.html").write_text(f'<a href="{reference}">Link</a>')
    errors = check_links.check_html_links(tmp_path)
    assert len(errors) == 1
    assert message in errors[0]
    assert errors[0].startswith("index.html:1:")


def test_html_link_check_ignores_the_unrendered_theme_macro_template(tmp_path):
    static = tmp_path / "_static"
    static.mkdir()
    (static / "webpack-macros.html").write_text(
        "<link href=\"{{ pathto('_static/theme.css', 1) }}\">"
    )
    (tmp_path / "index.html").write_text("<h1>Documentation</h1>")
    assert check_links.check_html_links(tmp_path) == []


def test_html_link_check_rejects_an_empty_build_directory(tmp_path):
    assert "no HTML files found" in check_links.check_html_links(tmp_path)[0]
