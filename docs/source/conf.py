"""Sphinx configuration for Trackyou documentation."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from trackyou import __version__  # noqa: E402

project = "Trackyou"
author = "Trackyou contributors"
release = __version__
version = __version__

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
]

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

autodoc_member_order = "bysource"
autodoc_typehints = "description"
napoleon_google_docstring = True
napoleon_numpy_docstring = True

html_theme = (
    "pydata_sphinx_theme"
    if importlib.util.find_spec("pydata_sphinx_theme")
    else "alabaster"
)
html_title = f"{project} {release}"
html_static_path: list[str] = []

if html_theme == "pydata_sphinx_theme":
    html_theme_options = {
        "navbar_align": "left",
        "navigation_with_keys": True,
        "show_nav_level": 2,
        "show_toc_level": 2,
        "secondary_sidebar_items": ["page-toc", "sourcelink"],
        "footer_start": ["copyright"],
        "footer_end": ["sphinx-version", "theme-version"],
    }
