"""
parsers/datastage_parser.py
============================
Deterministic parser for IBM DataStage export files.

Supported Formats
-----------------
+--------+------------------------------------------------------------------+
| Format | Signature / Detection                                            |
+========+==================================================================+
| A      | ``<?xml`` prefix → ElementTree XML parse                         |
+--------+------------------------------------------------------------------+
| B      | ``BEGIN HEADER … END HEADER`` + XML body (no declaration)        |
|        | → strip header, wrap in synthetic root, parse via ElementTree    |
+--------+------------------------------------------------------------------+
| C      | ``BEGIN``/``CDMSVersion`` + block-text body (no XML)             |
|        | → DSX proprietary grammar (PXStage{}, Begin PXStage…End, etc.)  |
+--------+------------------------------------------------------------------+
| D      | Regex fallback — broadest-spectrum last resort                   |
+--------+------------------------------------------------------------------+

Root causes fixed
-----------------
* **0 components — hybrid format (actual uploaded files):**
  Files beginning with ``BEGIN HEADER … END HEADER`` followed by
  ``<Job name="…"><Stage type="…"/>…</Job>`` were routed to the DSX
  text parser (no ``<?xml`` prefix), which found zero block patterns.
  Fix: ``_strip_text_header()`` detects and strips the plain-text header,
  then routes the XML body to ElementTree.

* **0 components — PXStage container format:**
  DataStage v8/v9/v11 uses ``PXStage { StageType "OracleConnectorPX" }``
  — stage type is *inside* the container, not the block keyword.
  Fix: ``_CONTAINER`` regex scans ``PXStage``/``DSStage``/``Stage``
  container blocks and reads ``StageType`` from within.

* **0 components — Begin/End keyword format (DataStage v11):**
  Some v11 exports use ``Begin PXStage … End`` (keyword-delimited,
  tab-indented) instead of brace-delimited blocks.
  Fix: ``_BEGIN_END_STAGE`` regex added to ``_parse_dsx_text()``.

* **Missing derivations from XML ``<Column>`` elements:**
  ``<Column derivation="…"/>`` carries expression data but a Python
  operator-precedence bug in the ``or`` chain meant it was skipped.
  Fix: expression extraction split into explicit ``if`` branches.
"""
from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path
from typing import Optional

from core.models import ParsedJob
from parsers.base_parser import BaseParser

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Stage taxonomy
# ---------------------------------------------------------------------------

CONNECTOR_STAGES: set[str] = {
    "SequentialFileStage", "SequentialFileConnector", "DataSet", "FileSet",
    "OracleConnectorPX", "OracleOCIStage",
    "DB2ConnectorPX", "DB2Connector", "DB2UDBAPIStage",
    "TeradataConnectorPX", "TeradataStage",
    "NetezzaConnectorPX", "NzStage",
    "ODBCConnectorPX", "ODBCStage", "JDBCConnectorPX",
    "SalesforceConnectorPX", "SnowflakeConnectorPX",
    "BigQueryConnectorPX", "S3ConnectorPX", "AzureBlobConnectorPX",
    "XMLInputStage", "XMLOutputStage",
    "KafkaConnectorPX", "MQConnectorPX", "JMSConnectorPX",
    "RestConnectorPX", "WebServicesStagePX",
    "FTPPluginStage", "SFTPPluginStage",
    "CsvConnector", "DelimitedFileConnector",
}

TRANSFORM_STAGES: set[str] = {
    "CTransformerStage", "Transformer", "BasicTransformer",
    "JoinStage", "MergeStage",
    "LookupStage", "SparseLookuPX",
    "AggregatorStage", "SortStage", "FilterStage",
    "FunnelStage", "CopyStage", "RemoveDupsStage",
    "ChangeCapture", "ChangeApply",
    "SCDStage", "DimensionStage",
    "PivotStage", "PXPivot", "UnpivotStage",
    "SurrogateKeyGeneratorPX", "ModifyStage",
    "DataQualityStage", "InvestigateStage",
}

CONTROL_STAGES: set[str] = {
    "Sequence", "JobActivity", "RoutineActivity",
    "ExceptionHandler", "StartLoopActivity", "EndLoopActivity",
    "UserVariableActivity", "ExecuteCommandActivity",
    "NotificationActivity", "WaitForFileActivity",
    "TerminatorStage",
}

STAGE_CATEGORY: dict[str, str] = {
    **{s: "Extraction/Loading" for s in CONNECTOR_STAGES},
    **{s: "Transformation"     for s in TRANSFORM_STAGES},
    **{s: "Orchestration"      for s in CONTROL_STAGES},
    "DataQualityStage": "Data Quality",
    "InvestigateStage": "Data Quality",
    "KafkaConnectorPX": "Streaming",
    "MQConnectorPX":    "Streaming",
    "JMSConnectorPX":   "Streaming",
}

STAGE_FLAGS: dict[str, set[str]] = {
    "has_cdc":           {"ChangeCapture", "ChangeApply"},
    "has_scd":           {"SCDStage", "DimensionStage"},
    "has_streaming":     {"KafkaConnectorPX", "MQConnectorPX", "JMSConnectorPX"},
    "has_parallel":      {"FunnelStage", "CopyStage"},
    "has_aggregation":   {"AggregatorStage"},
    "has_conditional":   {"FilterStage"},
    "has_error_handling":{"ExceptionHandler"},
    "has_external_calls":{"RestConnectorPX", "WebServicesStagePX"},
    "has_custom_code":   {
        "CTransformerStage", "Transformer", "BasicTransformer",
        "ExecuteCommandActivity", "RoutineActivity",
    },
}

ALL_STAGE_TYPES: set[str] = CONNECTOR_STAGES | TRANSFORM_STAGES | CONTROL_STAGES

# XML element names that carry data
STAGE_TAGS = {"stage", "Stage", "DSStage"}
LINK_TAGS  = {"link",  "Link",  "DSLink"}
PARAM_TAGS = {"DSParameter", "parameter", "Parameter"}
SQL_TAGS   = {"SQLStatement", "SelectStatement", "BeforeSQL", "AfterSQL", "UserSQL"}

# Stage-level attributes that reference table or file names
TABLE_ATTRS = {
    "tableName", "TableName", "schemaName", "SchemaName",
    "fileName", "FileName", "sourceTable", "targetTable",
}


# ---------------------------------------------------------------------------
# SQL analyser
# ---------------------------------------------------------------------------

class _SQLAnalyzer:
    _JOIN  = re.compile(r"\b(INNER|LEFT|RIGHT|FULL|CROSS|NATURAL)?\s*JOIN\b", re.I)
    _CTE   = re.compile(r"\bWITH\s+\w+\s+AS\s*\(", re.I)
    _WIN   = re.compile(
        r"\b(?:ROW_NUMBER|RANK|DENSE_RANK|LAG|LEAD|SUM|AVG|COUNT|MAX|MIN)"
        r"\s*\(.*?\)\s*OVER\b", re.I)
    _TABLE = re.compile(r"\bFROM\s+([\w.]+)|\bJOIN\s+([\w.]+)", re.I)
    _GROUP = re.compile(r"\bGROUP\s+BY\b", re.I)
    _UNION = re.compile(r"\bUNION\b", re.I)
    _CASE  = re.compile(r"\bCASE\s+WHEN\b", re.I)
    _DML   = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE|MERGE|TRUNCATE)\b",
                        re.I | re.M)

    def analyze(self, statements: list[str]) -> dict:
        empty: dict = {
            "join_count": 0, "unique_tables": [], "total_tables": 0,
            "has_cte": False, "has_window_functions": False,
            "has_union": False, "has_group_by": False,
            "has_case_when": False, "subquery_depth": 0, "dml_types": [],
        }
        if not statements:
            return empty
        tables: set[str] = set()
        joins = 0
        dml: set[str] = set()
        cte = win = union = grp = case = False
        max_sub = 0
        for sql in statements:
            if not sql or len(sql.strip()) < 5:
                continue
            for m in self._DML.findall(sql):
                dml.add(m.upper())
            for m in self._TABLE.finditer(sql):
                t = (m.group(1) or m.group(2) or "").strip().lower()
                if t and not t.startswith("("):
                    tables.add(t)
            joins += len(self._JOIN.findall(sql))
            if self._CTE.search(sql):   cte   = True
            if self._WIN.search(sql):   win   = True
            if self._UNION.search(sql): union = True
            if self._GROUP.search(sql): grp   = True
            if self._CASE.search(sql):  case  = True
            max_sub = max(max_sub, self._sub_depth(sql))
        return {
            "join_count": joins, "unique_tables": sorted(tables),
            "total_tables": len(tables), "has_cte": cte,
            "has_window_functions": win, "has_union": union,
            "has_group_by": grp, "has_case_when": case,
            "subquery_depth": max_sub, "dml_types": sorted(dml),
        }

    @staticmethod
    def _sub_depth(sql: str) -> int:
        depth = mx = 0
        u = sql.upper()
        for i in range(len(u) - 6):
            if u[i:i+7] == "(SELECT":
                depth += 1; mx = max(mx, depth)
            elif u[i] == ")" and depth > 0:
                depth -= 1
        return mx


# ---------------------------------------------------------------------------
# Expression analyser
# ---------------------------------------------------------------------------

class _ExpressionAnalyzer:
    _STR  = {"Trim", "LTrim", "RTrim", "Len", "Left", "Right", "Mid",
             "Upcase", "Downcase"}
    _DATE = {"Date", "Time", "DateDiff", "DateAdd", "OConv", "IConv",
             "Fmt", "Timestamp"}
    _NUM  = {"Abs", "Int", "Mod", "Rnd", "Sum", "Exp", "Sqrt",
             "Power", "Ceil", "Floor", "Round"}
    _IF   = re.compile(r"\bIF\b", re.I)
    _FN   = re.compile(r"\b([A-Z][A-Za-z0-9_]+)\s*\(", re.I)
    _DS   = re.compile(r"\b(DSLink|DSGet|DSSet|DSExecute|DSJobStatus)\b", re.I)

    def analyze(self, expressions: list[str]) -> dict:
        empty: dict = {
            "total_expressions": 0, "complex_derivation_count": 0,
            "has_if_else": False, "if_else_depth": 0,
            "has_string_functions": False, "has_date_functions": False,
            "has_numeric_functions": False, "has_routine_calls": False,
            "routine_names": [],
        }
        if not expressions:
            return empty
        routines: set[str] = set()
        max_if = cplx = 0
        has_if = has_s = has_d = has_n = has_r = False
        for expr in expressions:
            if not expr:
                continue
            if len(expr) > 100:
                cplx += 1
            n = len(self._IF.findall(expr))
            if n:
                has_if = True
                max_if = max(max_if, n)
            fs = {f for f in self._FN.findall(expr) if len(f) > 1}
            if fs & self._STR:  has_s = True
            if fs & self._DATE: has_d = True
            if fs & self._NUM:  has_n = True
            for m in self._DS.findall(expr):
                has_r = True
                routines.add(m)
        return {
            "total_expressions": len(expressions),
            "complex_derivation_count": cplx,
            "has_if_else": has_if, "if_else_depth": max_if,
            "has_string_functions": has_s, "has_date_functions": has_d,
            "has_numeric_functions": has_n, "has_routine_calls": has_r,
            "routine_names": sorted(routines),
        }


# ---------------------------------------------------------------------------
# Main parser
# ---------------------------------------------------------------------------

class DataStageParser(BaseParser):
    """
    Four-format parser for IBM DataStage export files.

    Instantiate once and call ``parse(path)`` per file.
    """

    SUPPORTED_EXTENSIONS = {".dsx", ".xml"}
    SOURCE_TECH          = "DataStage"

    # --- compiled patterns for DSX text format ---

    _ID_PAT  = re.compile(r"^\s*Identifier\s+\"([^\"]+)\"", re.M)
    _TBL_PAT = re.compile(r"\bTableName\s+\"([^\"]+)\"", re.I)

    # Brace-style DSLink { SourceStage "X" TargetStage "Y" }
    _LINK_BRACE = re.compile(
        r"\bDSLink\b[\s\S]*?\{[\s\S]*?SourceStage\s+\"([^\"]+)\"[\s\S]*?TargetStage\s+\"([^\"]+)\"[\s\S]*?\}",
        re.I)
    # Begin … End style DSLink
    _LINK_BEGIN = re.compile(
        r"Begin\s+DSLink\b(.*?)(?:\n|\r\n)\s*End\b", re.DOTALL)

    # Brace-style DSParameter { Identifier "X" }
    _PARAM_BRACE = re.compile(
        r"\bDSParameter\b[\s\S]*?\{[\s\S]*?Identifier\s+\"([^\"]+)\"",
        re.I)
    # Begin … End style parameter
    _PARAM_BEGIN = re.compile(
        r"Begin\s+(?:DSParameter|DSParameterDef)\b(.*?)(?:\n|\r\n)\s*End\b",
        re.DOTALL)

    # Stage type keyword directly before brace (Format C-1)
    _STAGE_KW = re.compile(
        r"\b(" + "|".join(re.escape(s) for s in ALL_STAGE_TYPES) + r")\b[\s\n]*\{",
        re.M)
    # PXStage/DSStage/Stage container with StageType inside (Format C-2)
    _CONTAINER = re.compile(r"\b(?:PXStage|DSStage|Stage)\b[\s\n]*\{", re.M)
    # Begin PXStage … End keyword block (Format C-4, DataStage v11)
    _BEGIN_STAGE = re.compile(
        r"Begin\s+(?:PXStage|DSStage|Stage)\b(.*?)(?:\n|\r\n)\s*End\b",
        re.DOTALL)

    def __init__(self) -> None:
        self._sql  = _SQLAnalyzer()
        self._expr = _ExpressionAnalyzer()

    # ------------------------------------------------------------------
    # Public entry point
    # ------------------------------------------------------------------

    def parse(self, path: Path) -> Optional[ParsedJob]:
        """Auto-detect format and parse *path*."""
        try:
            raw_bytes = path.read_bytes()
        except OSError as exc:
            logger.error("Cannot read %s: %s", path, exc)
            return None
        if not raw_bytes:
            return None

        size_kb   = self._size_kb(path)
        raw_bytes = self._strip_bom(raw_bytes)
        head      = raw_bytes[:512].decode("utf-8", errors="replace").lstrip()

        # Format A: genuine XML with declaration
        if head.startswith("<?xml"):
            raw = raw_bytes.decode("utf-8", errors="replace")
            return self._try_xml(raw, path, path.stem, size_kb)

        # Format B: plain-text header + XML body (no <?xml declaration)
        xml_body = self._strip_text_header(raw_bytes)
        if xml_body is not None:
            return self._try_xml(xml_body, path, path.stem, size_kb)

        # Format C: DSX proprietary block text
        for enc in ("utf-8", "latin-1", "cp1252"):
            try:
                raw = raw_bytes.decode(enc)
                return self._parse_dsx_text(raw, path, size_kb)
            except Exception:
                pass
        return self._parse_dsx_text(
            raw_bytes.decode("utf-8", errors="replace"), path, size_kb
        )

    # ------------------------------------------------------------------
    # Format detection helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _strip_bom(data: bytes) -> bytes:
        if data.startswith(b"\xef\xbb\xbf"):
            return data[3:]
        if data.startswith((b"\xff\xfe", b"\xfe\xff")):
            try:
                return data.decode("utf-16").encode("utf-8")
            except Exception:
                return data[2:]
        return data

    @staticmethod
    def _strip_text_header(raw_bytes: bytes) -> Optional[str]:
        """
        Detect ``BEGIN HEADER … END HEADER`` prefix and return the XML body.

        Returns ``None`` if the file does not have a text header + XML body.
        """
        try:
            text = raw_bytes.decode("utf-8", errors="replace")
        except Exception:
            return None

        upper = text[:2048].upper()
        if "BEGIN HEADER" not in upper and "CDMSVERSION" not in upper:
            return None

        # Find where the XML body starts (first '<' after END HEADER)
        end_pos = upper.find("END HEADER")
        search_from = (end_pos + len("END HEADER")) if end_pos != -1 else 0
        xml_start = text.find("<", search_from)
        if xml_start == -1:
            return None   # no XML body — pure DSX text

        xml_body = text[xml_start:].strip()
        # Confirm it is real XML markup, not a stray '<' in a value
        if not re.search(r"<\w", xml_body):
            return None

        return xml_body

    # ------------------------------------------------------------------
    # Format A / B: XML path
    # ------------------------------------------------------------------

    def _try_xml(
        self, raw: str, path: Path, job_name: str, size_kb: int
    ) -> ParsedJob:
        """Parse XML body, falling back to regex on ET failure."""
        # Wrap fragment documents (no <?xml declaration) in a synthetic root
        if not raw.lstrip().startswith("<?xml"):
            xml_to_parse = (
                '<?xml version="1.0" encoding="UTF-8"?><_root>' + raw + "</_root>"
            )
        else:
            xml_to_parse = raw
        try:
            root = ET.fromstring(xml_to_parse.encode("utf-8", errors="replace"))
            return self._parse_et(root, raw, path, job_name, size_kb)
        except ET.ParseError as exc:
            logger.warning(
                "ET parse failed for %s (%s) — falling back to regex",
                path.name, exc,
            )
            return self._parse_regex(raw, path, job_name, size_kb)

    def _parse_et(
        self, root, raw: str, path: Path, job_name: str, size_kb: int
    ) -> ParsedJob:
        """
        ElementTree parse for Formats A and B.

        Handles both the DataStage 11.7+ XMI schema and the hybrid
        ``<Job><Stage type="…"/></Job>`` schema.
        """
        sql_by:  dict[str, list[str]] = defaultdict(list)
        expr_by: dict[str, list[str]] = defaultdict(list)
        tbl_by:  dict[str, list[str]] = defaultdict(list)
        params:  list[str]            = []
        cur:     Optional[str]        = None

        # Single-pass scan — collect metadata
        for elem in root.iter():
            tag = self._strip_ns(elem.tag)
            att = {self._strip_ns(k): v for k, v in elem.attrib.items()}

            # Job name from <Job name="…"> or <DSJob name="…">
            if tag in ("Job", "DSJob"):
                jn = att.get("name", "")
                if jn:
                    job_name = jn

            # Track current stage context
            if tag in STAGE_TAGS:
                cur = att.get("name") or att.get("identifier")

            # SQL from element text or attribute
            if tag in SQL_TAGS and cur:
                t = (elem.text or "").strip() or att.get("SQLStatement", "").strip()
                if t and len(t) > 4:
                    sql_by[cur].append(t)

            # Expressions — derivation= on ANY element (Column, Expression, etc.)
            # Split into explicit branches to avoid operator-precedence bugs
            deriv = att.get("derivation") or att.get("Derivation")
            if not deriv:
                deriv = att.get("expression") or att.get("Expression")
            if not deriv and tag in {"expression", "Expression",
                                      "Derivation", "Constraint"}:
                deriv = (elem.text or "").strip()
            if deriv and len(deriv) > 2 and cur:
                expr_by[cur].append(deriv[:300])

            # Table / file references from stage-level attributes
            for attr_name in TABLE_ATTRS:
                val = att.get(attr_name, "").strip()
                if val and cur:
                    tbl_by[cur].append(val)

            # Parameters
            if tag in PARAM_TAGS:
                pname = att.get("name", "")
                if pname:
                    params.append(pname)

        # Second pass — build stage and link lists
        stages: list[dict] = []
        seen:   set[str]   = set()
        links:  list[dict] = []

        for elem in root.iter():
            tag = self._strip_ns(elem.tag)
            att = {self._strip_ns(k): v for k, v in elem.attrib.items()}

            if tag in STAGE_TAGS:
                stype = (att.get("type") or att.get("stageType") or
                         att.get("StageType") or "Unknown")
                sname = att.get("name") or att.get("identifier") or "unnamed"
                # Also grab stage-level table attributes here
                for attr_name in TABLE_ATTRS:
                    val = att.get(attr_name, "").strip()
                    if val:
                        tbl_by[sname].append(val)
                if sname not in seen:
                    seen.add(sname)
                    stages.append({
                        "name":   sname, "type":   stype,
                        "cat":    STAGE_CATEGORY.get(stype, "Unknown"),
                        "sqls":   sql_by.get(sname, []),
                        "exprs":  expr_by.get(sname, []),
                        "tables": list(set(tbl_by.get(sname, []))),
                    })

            elif tag in LINK_TAGS:
                src = att.get("sourceStage", att.get("from", ""))
                tgt = att.get("targetStage", att.get("to", ""))
                if src and tgt:
                    links.append({"src": src, "tgt": tgt})

            # InputPin/OutputPin partner= → implicit link
            elif tag in ("InputPin", "OutputPin"):
                partner = att.get("partner", "")
                parent  = self._parent_stage_name(elem, root)
                if partner and parent and parent != partner:
                    if tag == "OutputPin":
                        links.append({"src": parent, "tgt": partner})
                    else:
                        links.append({"src": partner, "tgt": parent})

        # Deduplicate links
        seen_lk: set[tuple] = set()
        dedup: list[dict] = []
        for lk in links:
            k = (lk["src"], lk["tgt"])
            if k not in seen_lk:
                seen_lk.add(k)
                dedup.append(lk)

        return self._build(stages, dedup, params, [], raw, path, job_name, size_kb)

    @staticmethod
    def _parent_stage_name(elem, root) -> Optional[str]:
        """Return the ``name`` attribute of the nearest ancestor Stage element."""
        for candidate in root.iter():
            tag = DataStageParser._strip_ns(candidate.tag)
            if tag in STAGE_TAGS:
                for child in candidate.iter():
                    if child is elem:
                        return candidate.attrib.get("name", "")
        return None

    # ------------------------------------------------------------------
    # Format C: DSX proprietary block text
    # ------------------------------------------------------------------

    def _parse_dsx_text(self, raw: str, path: Path, size_kb: int) -> ParsedJob:
        """
        Parse DataStage proprietary block-text format.

        Handles four sub-formats found in real exports:

        C-1  ``OracleConnectorPX { Identifier "X" … }``
        C-2  ``PXStage { StageType "OracleConnectorPX" … }``
        C-3  ``BEGIN STAGE … StageType "…" … END STAGE``
        C-4  ``Begin PXStage … StageType "…" … End``  (v11 tab-indented)
        """
        id_matches = self._ID_PAT.findall(raw)
        job_name   = id_matches[0] if id_matches else path.stem

        stages: list[dict] = []
        seen:   set[str]   = set()

        def _add(sname: str, stype: str, block: str) -> None:
            if sname and sname not in seen:
                seen.add(sname)
                stages.append({
                    "name":   sname, "type":   stype,
                    "cat":    STAGE_CATEGORY.get(stype, "Unknown"),
                    "sqls":   self._sqls(block),
                    "exprs":  self._exprs(block),
                    "tables": self._tables(block),
                })

        # C-1: type keyword directly before brace
        for m in self._STAGE_KW.finditer(raw):
            stype = m.group(1)
            bs    = m.end()
            block = raw[bs : self._block_end(raw, bs)]
            sname = self._qval(block, "Identifier") or self._qval(block, "Name")
            if not sname:
                sname = f"{stype}_{len(stages) + 1}"
            _add(sname, stype, block)

        # C-2: PXStage/DSStage/Stage container with StageType inside
        for m in self._CONTAINER.finditer(raw):
            bs    = m.end()
            block = raw[bs : self._block_end(raw, bs)]
            stype = self._qval(block, "StageType") or self._qval(block, "Type")
            sname = self._qval(block, "Identifier") or self._qval(block, "Name")
            if stype and sname:
                _add(sname, stype, block)

        # C-3: BEGIN STAGE / END STAGE blocks
        for m in re.finditer(r"BEGIN\s+STAGE\b(.*?)END\s+STAGE\b",
                              raw, re.I | re.DOTALL):
            blk   = m.group(1)
            sname = self._qval(blk, "Identifier") or self._qval(blk, "Name")
            stype = self._qval(blk, "StageType")  or self._qval(blk, "Type") or "Unknown"
            if sname:
                _add(sname, stype, blk)

        # C-4: Begin PXStage … End (tab-indented, DataStage v11)
        for m in self._BEGIN_STAGE.finditer(raw):
            blk   = m.group(1)
            stype = self._qval(blk, "StageType") or self._qval(blk, "Type")
            sname = self._qval(blk, "Identifier") or self._qval(blk, "Name")
            if stype and sname:
                _add(sname, stype, blk)

        # Links — brace style
        links: list[dict] = [
            {"src": m.group(1), "tgt": m.group(2)}
            for m in self._LINK_BRACE.finditer(raw)
        ]
        # Links — Begin … End style
        for m in self._LINK_BEGIN.finditer(raw):
            blk = m.group(1)
            src = self._qval(blk, "SourceStage")
            tgt = self._qval(blk, "TargetStage")
            if src and tgt:
                links.append({"src": src, "tgt": tgt})

        # Parameters — brace style
        params = list(set(self._PARAM_BRACE.findall(raw)))
        # Parameters — Begin … End style
        for m in self._PARAM_BEGIN.finditer(raw):
            pn = self._qval(m.group(1), "Identifier")
            if pn and pn not in params:
                params.append(pn)

        global_tables = list(set(self._TBL_PAT.findall(raw)))

        return self._build(
            stages, links, params, global_tables, raw, path, job_name, size_kb
        )

    # ------------------------------------------------------------------
    # DSX text extraction helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _block_end(text: str, start: int) -> int:
        depth = 1; i = start
        while i < len(text) and depth > 0:
            if text[i] == "{":   depth += 1
            elif text[i] == "}": depth -= 1
            i += 1
        return i

    @staticmethod
    def _qval(text: str, key: str) -> str:
        m = re.search(rf"\b{re.escape(key)}\s+\"([^\"]*)\"", text, re.I)
        return m.group(1).strip() if m else ""

    @staticmethod
    def _sqls(block: str) -> list[str]:
        result: list[str] = []
        for pat in (
            re.compile(r'\bSQLStatement\s+\"((?:[^\"\\]|\\.)+)\"', re.I | re.DOTALL),
            re.compile(r'\bSQL\s+\"((?:[^\"\\]|\\.)+)\"', re.I | re.DOTALL),
        ):
            for m in pat.finditer(block):
                s = m.group(1).replace('\\"', '"').strip()
                if len(s) > 4:
                    result.append(s[:500])
        return result[:5]

    @staticmethod
    def _exprs(block: str) -> list[str]:
        result: list[str] = []
        for pat in (
            re.compile(r'\bDerivation\s+\"((?:[^\"\\]|\\.)+)\"', re.I),
            re.compile(r'\bExpression\s+\"((?:[^\"\\]|\\.)+)\"', re.I),
        ):
            for m in pat.finditer(block):
                e = m.group(1).replace('\\"', '"').strip()
                if len(e) > 2:
                    result.append(e[:300])
        return result[:10]

    @staticmethod
    def _tables(block: str) -> list[str]:
        return [
            m.group(1).strip()
            for m in re.finditer(r'\bTableName\s+\"([^\"]+)\"', block, re.I)
        ]

    # ------------------------------------------------------------------
    # Format D: Regex fallback
    # ------------------------------------------------------------------

    def _parse_regex(
        self, raw: str, path: Path, job_name: str, size_kb: int
    ) -> ParsedJob:
        """Broadest-spectrum extraction for any unrecognised variant."""
        xml_pat = re.compile(
            r'(?:type=\"([^\"]+)\"[^>]*?name=\"([^\"]+)\"|name=\"([^\"]+)\"[^>]*?type=\"([^\"]+)\")',
            re.DOTALL)
        kw_pat = re.compile(
            r"\b(" + "|".join(re.escape(s) for s in ALL_STAGE_TYPES) + r")\b")

        stages: list[dict] = []
        seen:   set[str]   = set()

        for m in xml_pat.finditer(raw):
            stype = m.group(1) or m.group(4) or "Unknown"
            sname = m.group(2) or m.group(3) or "unnamed"
            if sname not in seen and stype not in ("Unknown", ""):
                seen.add(sname)
                stages.append({
                    "name": sname, "type": stype,
                    "cat":  STAGE_CATEGORY.get(stype, "Unknown"),
                    "sqls": [], "exprs": [], "tables": [],
                })

        if not stages:
            ct: Counter = Counter()
            for m in kw_pat.finditer(raw):
                st = m.group(1); sn = f"{st}_{ct[st]+1}"; ct[st] += 1
                if sn not in seen:
                    seen.add(sn)
                    stages.append({
                        "name": sn, "type": st,
                        "cat":  STAGE_CATEGORY.get(st, "Unknown"),
                        "sqls": [], "exprs": [], "tables": [],
                    })

        sql_pat = re.compile(r"<SQLStatement[^>]*>(.*?)</SQLStatement>",
                             re.DOTALL | re.I)
        sql2    = re.compile(r'\bSQLStatement\s+\"((?:[^\"\\]|\\.)+)\"', re.I)
        all_sql = ([m.group(1).strip() for m in sql_pat.finditer(raw)] +
                   [m.group(1).replace('\\"', '"').strip()
                    for m in sql2.finditer(raw)])
        if stages and all_sql:
            stages[0]["sqls"] = all_sql[:5]

        prm  = re.compile(r'<(?:DSParameter|parameter)[^>]*?name=\"([^\"]+)\"'
)
        prm2 = re.compile(r'DSParameter\s*\{.*?Identifier\s+\"([^\"]+)\"',
                          re.I | re.DOTALL)
        params = list(set(
            [m.group(1) for m in prm.finditer(raw)] +
            [m.group(1) for m in prm2.finditer(raw)]
        ))

        tbls = list(set(self._TBL_PAT.findall(raw)))
        return self._build(stages, [], params, tbls, raw, path, job_name, size_kb)

    # ------------------------------------------------------------------
    # Common builder
    # ------------------------------------------------------------------

    def _build(
        self,
        stages:       list[dict],
        links:        list[dict],
        params:       list[str],
        extra_tables: list[str],
        raw:          str,
        path:         Path,
        job_name:     str,
        size_kb:      int,
    ) -> ParsedJob:
        stage_ct  = Counter(s["type"] for s in stages)
        all_sql   = [sq for s in stages for sq in s.get("sqls",  [])]
        all_exprs = [ex for s in stages for ex in s.get("exprs", [])]
        all_tbls  = [tb for s in stages for tb in s.get("tables",[])]
        all_tbls.extend(extra_tables)
        for sql in all_sql:
            for m in re.finditer(r"\b(?:FROM|JOIN)\s+([\w.]+)", sql, re.I):
                all_tbls.append(m.group(1).lower())

        sql_m  = self._sql.analyze(all_sql)
        expr_m = self._expr.analyze(all_exprs)

        type_set = set(stage_ct.keys())
        flags    = {f: bool(type_set & ts) for f, ts in STAGE_FLAGS.items()}
        if expr_m["total_expressions"] > 0:
            flags["has_custom_code"] = True

        has_ebcdic = "EBCDIC" in raw.upper()

        outgoing    = {lk["src"] for lk in links}
        incoming    = {lk["tgt"] for lk in links}
        src_stages  = {s["name"] for s in stages
                       if s["name"] not in incoming and s["type"] in CONNECTOR_STAGES}
        sink_stages = {s["name"] for s in stages
                       if s["name"] not in outgoing and s["type"] in CONNECTOR_STAGES}
        tgt_tbls = list(set(
            t for s in stages if s["name"] in sink_stages
            for t in s.get("tables", [])
        ))
        all_tbls_dedup = list(set(all_tbls))[:30]

        # LLM context
        lines = [
            f"=== DATASTAGE JOB: {job_name} ===",
            f"File: {path.name}  Size: {size_kb}KB", "",
            "--- STAGE INVENTORY ---",
            f"Total stages : {len(stages)}",
            f"Total links  : {len(links)}",
            "Stage types:",
        ]
        for st, cnt in sorted(stage_ct.items(), key=lambda x: -x[1])[:15]:
            lines.append(f"  {st}: {cnt}")
        lines += [
            "", "--- SQL METRICS ---",
            f"Join count      : {sql_m.get('join_count', 0)}",
            f"Has CTEs        : {sql_m.get('has_cte', False)}",
            f"Has window funcs: {sql_m.get('has_window_functions', False)}",
            f"Subquery depth  : {sql_m.get('subquery_depth', 0)}",
            "", "--- FLAGS ---",
        ]
        for k, v in sorted(flags.items()):
            lines.append(f"  {k}: {v}")
        if all_tbls_dedup:
            lines.append(f"\nTables: {', '.join(all_tbls_dedup[:15])}")
        if params:
            lines.append(f"Parameters: {', '.join(params[:10])}")
        llm_ctx = "\n".join(lines)

        notes: list[str] = []
        if flags.get("has_cdc"):
            notes.append("CDC pattern: ChangeCapture+ChangeApply detected")
        if flags.get("has_scd"):
            notes.append("SCD: SCDStage or DimensionStage present")
        if expr_m.get("has_routine_calls"):
            notes.append(f"External routines: {', '.join(expr_m.get('routine_names', []))}")
        if has_ebcdic:
            notes.append("EBCDIC format — mainframe source, encoding conversion needed")

        return ParsedJob(
            job_name           = job_name,
            file_path          = str(path),
            file_size_kb       = size_kb,
            source_tech        = self.SOURCE_TECH,
            component_count    = len(stages),
            connection_count   = len(links),
            component_types    = dict(stage_ct),
            source_objects     = all_tbls_dedup[:20],
            target_objects     = tgt_tbls[:10],
            parameters         = list(set(params))[:20],
            sql_snippets       = all_sql[:20],
            expressions        = all_exprs[:20],
            has_custom_code    = flags.get("has_custom_code",    False),
            has_cdc            = flags.get("has_cdc",            False),
            has_scd            = flags.get("has_scd",            False),
            has_streaming      = flags.get("has_streaming",      False),
            has_parallel       = flags.get("has_parallel",       False),
            has_conditional    = flags.get("has_conditional",    False),
            has_aggregation    = flags.get("has_aggregation",    False),
            has_error_handling = flags.get("has_error_handling", False),
            has_external_calls = flags.get("has_external_calls", False),
            tech_notes         = notes,
            llm_context        = llm_ctx,
            raw_excerpt        = raw[:2500],
        )

    @staticmethod
    def _strip_ns(tag: str) -> str:
        return tag.split("}")[-1] if "}" in tag else tag
