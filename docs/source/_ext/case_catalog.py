"""Sphinx bridge for the dependency-free case documentation generator."""

from pathlib import Path

from sphinx.errors import SphinxError
from sphinx.util import logging

from takler_test_suite.case_docs import CaseDocumentationError, generate_case_docs
from takler_test_suite.harness.catalog import CatalogError

logger = logging.getLogger(__name__)


def generate(app):
    source = Path(app.srcdir).resolve()
    root = source.parents[1]
    try:
        count = generate_case_docs(root, source / "_generated")
    except (CatalogError, CaseDocumentationError, OSError) as exc:
        raise SphinxError(f"Cannot generate case documentation: {exc}") from exc
    logger.info("generated reference pages for %s executable cases", count)


def setup(app):
    app.connect("builder-inited", generate)
    return {"version": "1", "parallel_read_safe": True}
