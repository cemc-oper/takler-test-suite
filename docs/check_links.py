#!/usr/bin/env python3
"""Check local file and fragment references in a built Sphinx HTML tree."""

import argparse
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


class PageParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.anchors = set()
        self.references = []

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if values.get("id"):
            self.anchors.add(values["id"])
        if tag == "a" and values.get("name"):
            self.anchors.add(values["name"])
        for attribute in ("href", "src"):
            if values.get(attribute) is not None:
                self.references.append((values[attribute], self.getpos()[0]))


def _html_pages(root):
    root = Path(root).resolve()
    return sorted(
        path
        for path in root.rglob("*.html")
        if path.relative_to(root).as_posix() != "_static/webpack-macros.html"
    )


def check_html_links(build_dir):
    """Return human-readable errors for missing local targets and fragments."""
    root = Path(build_dir).resolve()
    paths = _html_pages(root)
    if not paths:
        return [f"{root}: no HTML files found"]

    pages = {}
    for path in paths:
        parser = PageParser()
        parser.feed(path.read_text(encoding="utf-8"))
        pages[path] = parser

    errors = []
    for page, parser in pages.items():
        label = page.relative_to(root)
        for reference, line in parser.references:
            try:
                url = urlsplit(reference)
            except ValueError as exc:
                errors.append(f"{label}:{line}: invalid URL {reference!r}: {exc}")
                continue
            if url.scheme or url.netloc:
                continue

            path = unquote(url.path)
            target = (
                page
                if not path
                else (
                    root / path.lstrip("/")
                    if path.startswith("/")
                    else page.parent / path
                )
            )
            target = target.resolve()
            if not target.is_relative_to(root):
                errors.append(
                    f"{label}:{line}: local target escapes build directory: {reference}"
                )
                continue
            if target.is_dir():
                target /= "index.html"
            if not target.is_file():
                errors.append(f"{label}:{line}: missing local target: {reference}")
                continue

            fragment = unquote(url.fragment)
            if fragment and target.suffix.lower() in {".htm", ".html"}:
                target_parser = pages.get(target)
                if target_parser is None or fragment not in target_parser.anchors:
                    errors.append(f"{label}:{line}: missing fragment: {reference}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build_dir", type=Path, help="Sphinx HTML output directory")
    args = parser.parse_args()
    errors = check_html_links(args.build_dir)
    if errors:
        print("\n".join(errors))
        print(f"Local HTML link check failed with {len(errors)} error(s).")
        return 1
    count = len(_html_pages(args.build_dir))
    print(f"Checked {count} HTML pages; all local targets and fragments exist.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
