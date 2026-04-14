"""
parsers/base_parser.py
======================
Abstract base class that every ETL parser must implement.

Design
------
Each parser is responsible for **one source technology only** (DataStage,
Ab Initio, Apache Beam, or Apache Airflow). The parsers are purely
**deterministic** — they perform no LLM calls.  All analysis is based on
static parsing of the source file content.

The ``BaseParser`` contract guarantees that every parser:

1. Accepts a ``pathlib.Path`` pointing to a source file.
2. Returns a normalised ``ParsedJob`` regardless of the source technology.
3. Exposes the supported file extensions via ``SUPPORTED_EXTENSIONS``.

A ``ParserRegistry`` singleton maps ``FileType`` values to concrete parser
instances, allowing the ``AnalyzerAgent`` to dispatch without ``if/elif``
chains.

Usage
-----
::

    from parsers.base_parser import ParserRegistry
    from core.models import FileType

    registry = ParserRegistry.default()
    parser   = registry.get(FileType.DATASTAGE)
    job      = parser.parse(Path("customer_load.dsx"))
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional

from core.models import FileType, ParsedJob

logger = logging.getLogger(__name__)


class BaseParser(ABC):
    """
    Abstract base class for all ETL source-file parsers.

    Subclasses must implement :meth:`parse` and set :attr:`SUPPORTED_EXTENSIONS`.
    The ``parse`` method must **never** raise on malformed input — it should
    fall back to regex extraction and return the best partial result it can.

    Class Attributes
    ----------------
    SUPPORTED_EXTENSIONS:
        Set of lowercase file extensions handled by this parser,
        e.g. ``{".dsx", ".xml"}``.
    SOURCE_TECH:
        Human-readable technology name written into ``ParsedJob.source_tech``.
    """

    SUPPORTED_EXTENSIONS: set[str] = set()
    SOURCE_TECH: str = "Unknown"

    def can_parse(self, path: Path) -> bool:
        """
        Return ``True`` if this parser can handle *path* based on its extension.

        Parameters
        ----------
        path:
            Path to the candidate source file.
        """
        return path.suffix.lower() in self.SUPPORTED_EXTENSIONS

    @abstractmethod
    def parse(self, path: Path) -> Optional[ParsedJob]:
        """
        Parse *path* and return a normalised ``ParsedJob``.

        This method must:

        * Never raise an exception — catch all errors internally.
        * Return ``None`` only if the file is completely unparseable
          (e.g. binary file, wrong technology).
        * Prefer partial results over ``None`` whenever any metadata
          can be extracted.

        Parameters
        ----------
        path:
            Absolute path to the ETL source file.

        Returns
        -------
        ParsedJob or None
            Normalised job representation, or ``None`` if parsing failed
            completely.
        """

    # ── Shared helpers available to all subclasses ────────────────────

    @staticmethod
    def _read(path: Path) -> str:
        """
        Read *path* as UTF-8 text, replacing invalid bytes.

        Returns an empty string if the file cannot be opened.
        """
        try:
            return path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            logger.error("Cannot read %s: %s", path, exc)
            return ""

    @staticmethod
    def _size_kb(path: Path) -> int:
        """Return file size in KB (minimum 1)."""
        try:
            return max(1, path.stat().st_size // 1024)
        except OSError:
            return 1


# ---------------------------------------------------------------------------
# Parser registry
# ---------------------------------------------------------------------------

class ParserRegistry:
    """
    Maps ``FileType`` enum values to concrete ``BaseParser`` instances.

    Use :meth:`default` to obtain a registry pre-loaded with all four
    built-in parsers.  Add custom parsers with :meth:`register`.

    Example
    -------
    ::

        registry = ParserRegistry.default()
        parser   = registry.get(FileType.ABINITIO)
        job      = parser.parse(Path("graph.mp"))
    """

    def __init__(self) -> None:
        self._parsers: dict[FileType, BaseParser] = {}

    def register(self, file_type: FileType, parser: BaseParser) -> None:
        """
        Register *parser* for *file_type*.

        Parameters
        ----------
        file_type:
            The ``FileType`` this parser handles.
        parser:
            Concrete ``BaseParser`` subclass instance.
        """
        self._parsers[file_type] = parser

    def get(self, file_type: FileType) -> Optional[BaseParser]:
        """
        Return the registered parser for *file_type*, or ``None``.

        Parameters
        ----------
        file_type:
            Source ETL technology to look up.
        """
        return self._parsers.get(file_type)

    def parse(self, path: Path, file_type: FileType) -> Optional[ParsedJob]:
        """
        Dispatch *path* to the correct parser and return a ``ParsedJob``.

        Tries the registered parser first.  Falls back to content-based
        heuristics for ``.py`` files (Beam vs Airflow auto-detection).

        Parameters
        ----------
        path:
            Source file to parse.
        file_type:
            Declared source technology (may be overridden by content detection
            for Python files).

        Returns
        -------
        ParsedJob or None
        """
        # Content-based auto-detection for Python files
        if path.suffix.lower() == ".py":
            file_type = self._detect_python_type(path)

        parser = self.get(file_type)
        if parser is None:
            logger.warning("No parser registered for %s", file_type)
            return None

        if not parser.can_parse(path) and path.suffix.lower() != ".py":
            logger.warning(
                "Parser %s does not support extension %s",
                type(parser).__name__, path.suffix,
            )
            return None

        logger.debug("Parsing %s with %s", path.name, type(parser).__name__)
        return parser.parse(path)

    @staticmethod
    def _detect_python_type(path: Path) -> FileType:
        """
        Heuristically detect whether a ``.py`` file is a Beam pipeline or
        an Airflow DAG by inspecting import statements.
        """
        try:
            head = path.read_text(encoding="utf-8", errors="replace")[:2000]
        except OSError:
            return FileType.BEAM

        if "from airflow" in head or "import DAG" in head or "with DAG" in head:
            return FileType.AIRFLOW
        return FileType.BEAM

    @classmethod
    def default(cls) -> "ParserRegistry":
        """
        Create and return a registry pre-loaded with all built-in parsers.

        Imports are deferred to avoid circular dependencies and to allow
        partial installations (e.g. a project without ``ast`` — though that
        is part of the standard library).

        Returns
        -------
        ParserRegistry
            Registry containing DataStage, AbInitio, Beam, and Airflow parsers.
        """
        from parsers.datastage_parser import DataStageParser
        from parsers.abinitio_parser  import AbInitioParser
        from parsers.beam_parser      import BeamParser
        from parsers.airflow_parser   import AirflowParser

        registry = cls()
        registry.register(FileType.DATASTAGE, DataStageParser())
        registry.register(FileType.ABINITIO,  AbInitioParser())
        registry.register(FileType.BEAM,      BeamParser())
        registry.register(FileType.AIRFLOW,   AirflowParser())
        return registry
