# docs/conf.py
# =============================================================================
# Sphinx documentation configuration for ETL Modernization Analyzer.
#
# Build HTML docs:
#     cd docs && make html
# Build PDF (requires LaTeX):
#     cd docs && make latexpdf
# Auto-reload during development:
#     sphinx-autobuild docs docs/_build/html
# =============================================================================

import os
import sys

# Add project root to sys.path so autodoc can import all modules
sys.path.insert(0, os.path.abspath(".."))

# ── Project information ───────────────────────────────────────────────────

project   = "ETL Modernization Analyzer"
copyright = "2026, Data Engineering Team"
author    = "Data Engineering Team"
release   = "1.0.0"

# ── General configuration ─────────────────────────────────────────────────

extensions = [
    "sphinx.ext.autodoc",        # Auto-generate docs from docstrings
    "sphinx.ext.autosummary",    # Generate summary tables
    "sphinx.ext.napoleon",       # Support NumPy / Google docstring styles
    "sphinx.ext.viewcode",       # Add links to source code
    "sphinx.ext.intersphinx",    # Link to external Sphinx docs
    "sphinx.ext.todo",           # TODO directives
    "sphinx.ext.coverage",       # Coverage checking
    "sphinx_autodoc_typehints",  # Type hints in signatures (pip install sphinx-autodoc-typehints)
]

# autodoc settings
autodoc_default_options = {
    "members":          True,
    "undoc-members":    False,   # skip undocumented members
    "private-members":  False,
    "show-inheritance": True,
    "member-order":     "bysource",
}
autodoc_typehints          = "description"   # render type hints as param descriptions
autodoc_class_signature    = "separated"
autosummary_generate       = True

# Napoleon settings (Google-style docstrings)
napoleon_google_docstring  = True
napoleon_numpy_docstring   = False
napoleon_include_init_with_doc = True

# intersphinx: link to Python stdlib and popular libraries
intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "anthropic": ("https://docs.anthropic.com/", None),
}

todo_include_todos = True

templates_path   = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

# ── HTML output ───────────────────────────────────────────────────────────

html_theme = "sphinx_rtd_theme"   # pip install sphinx-rtd-theme
html_static_path = ["_static"]
html_theme_options = {
    "navigation_depth": 4,
    "titles_only":      False,
}

# ── Source code links ─────────────────────────────────────────────────────

html_show_sourcelink = True
