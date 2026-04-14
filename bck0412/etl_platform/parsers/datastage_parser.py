"""
parsers/datastage_parser.py
============================
Deterministic parser for IBM DataStage DSX and XML export files.

Root Cause of ET Parse Failures
---------------------------------
Real IBM DataStage ``.dsx`` export files are **NOT XML**.  They use a
proprietary block-based key-value text format that DataStage has used
since v7.  The format begins with a ``CDMSVersion`` header line, **not**
``<?xml``.  When Python's ``ElementTree.fromstring()`` receives this text
it immediately fails with "syntax error: line 1, column 0" because it
expects a ``<`` character.

DataStage DSX format (proprietary text)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
::

    CDMSVersion "7.0"
    ExportDate "2023-11-15 10:30:00"
    BEGIN HEADER
        ServerVersion "11.7.1.0"
    END HEADER
    BEGIN DSJOB
        Identifier "JOB_ASSET_DEPRECIATION"
        ...
        CTransformerStage {
            Identifier "XFORM_1"
            ...
        }
        DSLink { SourceStage "SRC" TargetStage "XFORM_1" }
    END DSJOB

DataStage XML format (11.7+ XMI export)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Starts with ``<?xml version="1.0" encoding="UTF-8"?>`` — handled by
ElementTree.

Parsing cascade (three layers)
--------------------------------
1. **Format detection** — inspect first 512 bytes for ``<?xml`` vs DSX text
2. **DSX text parser** — regex-based extraction tuned to the DSX block grammar
3. **XML parser** — ElementTree for ``.xml`` XMI exports
4. **Regex fallback** — broadest-spectrum extraction as last resort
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

# ── Stage taxonomy ────────────────────────────────────────────────────────────

CONNECTOR_STAGES: set[str] = {
    "SequentialFileStage", "DataSet", "FileSet",
    "OracleConnectorPX", "OracleOCIStage",
    "DB2ConnectorPX", "DB2UDBAPIStage",
    "TeradataConnectorPX", "TeradataStage",
    "NetezzaConnectorPX", "NzStage",
    "ODBCConnectorPX", "ODBCStage", "JDBCConnectorPX",
    "SalesforceConnectorPX", "SnowflakeConnectorPX",
    "BigQueryConnectorPX", "S3ConnectorPX",
    "AzureBlobConnectorPX",
    "XMLInputStage", "XMLOutputStage",
    "KafkaConnectorPX", "MQConnectorPX", "JMSConnectorPX",
    "RestConnectorPX", "WebServicesStagePX",
    "FTPPluginStage", "SFTPPluginStage",
}

TRANSFORM_STAGES: set[str] = {
    "CTransformerStage", "Transformer", "BasicTransformer",
    "JoinStage", "MergeStage",
    "LookupStage", "SparseLookuPX",
    "AggregatorStage",
    "SortStage",
    "FilterStage",
    "FunnelStage", "CopyStage",
    "RemoveDupsStage",
    "ChangeCapture", "ChangeApply",
    "SCDStage", "DimensionStage",
    "PivotStage", "PXPivot", "UnpivotStage",
    "SurrogateKeyGeneratorPX",
    "ModifyStage",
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
    "has_custom_code":   {"CTransformerStage", "Transformer", "BasicTransformer",
                          "ExecuteCommandActivity", "RoutineActivity"},
}

ALL_KNOWN_STAGE_TYPES: set[str] = CONNECTOR_STAGES | TRANSFORM_STAGES | CONTROL_STAGES

STAGE_TAGS = {"stage", "Stage", "DSStage"}
LINK_TAGS  = {"link",  "Link",  "DSLink"}
PARAM_TAGS = {"DSParameter", "parameter", "Parameter"}
SQL_TAGS   = {"SQLStatement", "SelectStatement", "BeforeSQL", "AfterSQL", "UserSQL"}
EXPR_TAGS  = {"expression", "Expression", "Derivation", "Constraint"}


# ── SQL analyser ──────────────────────────────────────────────────────────────

class _SQLAnalyzer:
    """Analyses SQL statements embedded in a DataStage job."""

    _JOIN  = re.compile(r'\b(INNER|LEFT|RIGHT|FULL|CROSS|NATURAL)?\s*JOIN\b', re.I)
    _CTE   = re.compile(r'\bWITH\s+\w+\s+AS\s*\(', re.I)
    _WIN   = re.compile(r'\b(?:ROW_NUMBER|RANK|DENSE_RANK|LAG|LEAD|SUM|AVG|COUNT|MAX|MIN)'
                        r'\s*\(.*?\)\s*OVER\b', re.I)
    _TABLE = re.compile(r'\bFROM\s+([\w.]+)|\bJOIN\s+([\w.]+)', re.I)
    _GROUP = re.compile(r'\bGROUP\s+BY\b', re.I)
    _UNION = re.compile(r'\bUNION\b', re.I)
    _CASE  = re.compile(r'\bCASE\s+WHEN\b', re.I)
    _DML   = re.compile(r'^\s*(SELECT|INSERT|UPDATE|DELETE|MERGE|TRUNCATE)\b', re.I | re.M)

    def analyze(self, statements: list[str]) -> dict:
        if not statements:
            return {"join_count": 0, "unique_tables": [], "total_tables": 0,
                    "has_cte": False, "has_window_functions": False,
                    "has_union": False, "has_group_by": False,
                    "has_case_when": False, "subquery_depth": 0, "dml_types": []}
        tables: set[str] = set()
        join_count = 0
        dml: set[str] = set()
        has_cte = has_win = has_union = has_grp = has_case = False
        max_sub = 0
        for sql in statements:
            if not sql or len(sql.strip()) < 5:
                continue
            for m in self._DML.findall(sql): dml.add(m.upper())
            for m in self._TABLE.finditer(sql):
                t = (m.group(1) or m.group(2) or "").strip().lower()
                if t and not t.startswith("("): tables.add(t)
            join_count += len(self._JOIN.findall(sql))
            if self._CTE.search(sql):   has_cte  = True
            if self._WIN.search(sql):   has_win  = True
            if self._UNION.search(sql): has_union= True
            if self._GROUP.search(sql): has_grp  = True
            if self._CASE.search(sql):  has_case = True
            max_sub = max(max_sub, self._sub_depth(sql))
        return {
            "join_count": join_count, "unique_tables": sorted(tables),
            "total_tables": len(tables), "has_cte": has_cte,
            "has_window_functions": has_win, "has_union": has_union,
            "has_group_by": has_grp, "has_case_when": has_case,
            "subquery_depth": max_sub, "dml_types": sorted(dml),
        }

    @staticmethod
    def _sub_depth(sql: str) -> int:
        depth = mx = 0
        u = sql.upper()
        for i in range(len(u) - 6):
            if u[i:i+7] == "(SELECT": depth += 1; mx = max(mx, depth)
            elif u[i] == ")" and depth > 0: depth -= 1
        return mx


# ── Expression analyser ───────────────────────────────────────────────────────

class _ExpressionAnalyzer:
    """Analyses DataStage BASIC/transformer derivation expressions."""

    _STR  = {"Trim","LTrim","RTrim","Len","Left","Right","Mid","Upcase","Downcase"}
    _DATE = {"Date","Time","DateDiff","DateAdd","OConv","IConv","Fmt","Timestamp"}
    _NUM  = {"Abs","Int","Mod","Rnd","Sum","Exp","Sqrt","Power","Ceil","Floor","Round"}
    _IF   = re.compile(r'\bIF\b', re.I)
    _FN   = re.compile(r'\b([A-Z][A-Za-z0-9_]+)\s*\(', re.I)
    _DS   = re.compile(r'\b(DSLink|DSGet|DSSet|DSExecute|DSJobStatus)\b', re.I)

    def analyze(self, expressions: list[str]) -> dict:
        if not expressions:
            return {"total_expressions": 0, "complex_derivation_count": 0,
                    "has_if_else": False, "if_else_depth": 0,
                    "has_string_functions": False, "has_date_functions": False,
                    "has_numeric_functions": False, "has_routine_calls": False,
                    "routine_names": []}
        funcs: set[str] = set()
        routines: set[str] = set()
        max_if = cplx = 0
        has_if = has_s = has_d = has_n = has_r = False
        for expr in expressions:
            if not expr: continue
            if len(expr) > 100: cplx += 1
            n = len(self._IF.findall(expr))
            if n: has_if = True; max_if = max(max_if, n)
            fs = {f for f in self._FN.findall(expr) if len(f) > 1}
            funcs.update(fs)
            if fs & self._STR: has_s = True
            if fs & self._DATE: has_d = True
            if fs & self._NUM:  has_n = True
            for m in self._DS.findall(expr): has_r = True; routines.add(m)
        return {
            "total_expressions": len(expressions),
            "complex_derivation_count": cplx,
            "has_if_else": has_if, "if_else_depth": max_if,
            "has_string_functions": has_s, "has_date_functions": has_d,
            "has_numeric_functions": has_n, "has_routine_calls": has_r,
            "routine_names": sorted(routines),
        }


# ── Main parser ───────────────────────────────────────────────────────────────

class DataStageParser(BaseParser):
    """
    Three-layer parser for IBM DataStage DSX (proprietary text) and XML exports.

    Layer 1 — Format detection
        Inspects first 512 bytes:
        * ``<?xml`` prefix → XML path (Layer 2b)
        * Everything else → DSX text path (Layer 2a)

    Layer 2a — DSX text parser (``_parse_dsx_text``)
        Regex extraction tuned to the DataStage proprietary block grammar.
        No dependency on XML parsing whatsoever.

    Layer 2b — XML parser (``_parse_et``)
        ElementTree parse for DataStage 11.7+ XMI ``.xml`` exports.

    Layer 3 — Regex fallback (``_parse_regex``)
        Broadest-spectrum extraction; handles both DSX text and malformed XML.
    """

    SUPPORTED_EXTENSIONS = {".dsx", ".xml"}
    SOURCE_TECH          = "DataStage"

    # DSX text format patterns
    _ID_PAT   = re.compile(r'^\s*Identifier\s+"([^"]+)"', re.M)
    _TBL_PAT  = re.compile(r'\bTableName\s+"([^"]+)"', re.I)
    _LINK_PAT = re.compile(
        r'\bDSLink\b[^{]*\{[^}]*?SourceStage\s+"([^"]+)"[^}]*?TargetStage\s+"([^"]+)"',
        re.I | re.DOTALL)
    _PARAM_PAT = re.compile(
        r'\bDSParameter\b.*?Identifier\s+"([^"]+)"', re.I | re.DOTALL)
    # Stage-type keyword immediately followed by optional whitespace and {
    _STAGE_KW = re.compile(
        r'\b(' + '|'.join(re.escape(s) for s in ALL_KNOWN_STAGE_TYPES) + r')\b\s*\{',
        re.M)

    def __init__(self) -> None:
        self._sql  = _SQLAnalyzer()
        self._expr = _ExpressionAnalyzer()

    # ── Public entry point ────────────────────────────────────────────

    def parse(self, path: Path) -> Optional[ParsedJob]:
        """Auto-detect format and parse *path*."""
        try:
            raw_bytes = path.read_bytes()
        except OSError as exc:
            logger.error("Cannot read %s: %s", path, exc)
            return None
        if not raw_bytes:
            return None

        size_kb = self._size_kb(path)

        # Strip BOM
        raw_bytes = self._strip_bom(raw_bytes)

        # Decode for format sniffing (first 512 bytes)
        head = raw_bytes[:512].decode("utf-8", errors="replace").lstrip()

        if head.startswith("<?xml"):
            # XML path (DataStage 11.7+ XMI format)
            raw = raw_bytes.decode("utf-8", errors="replace")
            return self._try_xml(raw, path, path.stem, size_kb)
        else:
            # DSX proprietary text path
            # Try common encodings used by DataStage on different OS
            for enc in ("utf-8", "latin-1", "cp1252"):
                try:
                    raw = raw_bytes.decode(enc)
                    return self._parse_dsx_text(raw, path, size_kb)
                except Exception:
                    pass
            raw = raw_bytes.decode("utf-8", errors="replace")
            return self._parse_dsx_text(raw, path, size_kb)

    # ── Format detection helper ────────────────────────────────────────

    @staticmethod
    def _strip_bom(data: bytes) -> bytes:
        """Strip UTF-8 or UTF-16 BOM."""
        if data.startswith(b"\xef\xbb\xbf"):
            return data[3:]
        if data.startswith((b"\xff\xfe", b"\xfe\xff")):
            try:
                return data.decode("utf-16").encode("utf-8")
            except Exception:
                return data[2:]
        return data

    # ── Layer 2a: DSX proprietary text parser ─────────────────────────

    def _parse_dsx_text(self, raw: str, path: Path, size_kb: int) -> ParsedJob:
        """
        Parse DataStage ``.dsx`` proprietary block-format files.

        Handles three real-world DataStage stage-declaration formats:

        Format A — Stage type is the block identifier (v7/older style)::

            OracleConnectorPX {
                Identifier "SRC_EMP"
                ...
            }

        Format B — PXStage/DSStage container with StageType inside
                   (most common in DataStage v8/v9/v11)::

            PXStage {
                StageType "OracleConnectorPX"
                Identifier "SRC_EMP"
                ...
            }

        Format C — BEGIN STAGE/END STAGE keyed blocks (legacy)::

            BEGIN STAGE
                StageType "OracleConnectorPX"
                Identifier "SRC_EMP"
            END STAGE
        """
        # ── Job name ──────────────────────────────────────────────────
        id_matches = self._ID_PAT.findall(raw)
        job_name   = id_matches[0] if id_matches else path.stem

        stages: list[dict] = []
        seen:   set[str]   = set()

        # ── Format A: StageType keyword immediately precedes { ─────────
        # e.g.  OracleConnectorPX { ... }
        for m in self._STAGE_KW.finditer(raw):
            stype       = m.group(1)
            block_start = m.end()
            block_end   = self._block_end(raw, block_start)
            block       = raw[block_start:block_end]
            sname       = self._qval(block, "Identifier") or self._qval(block, "Name")
            if not sname:
                sname = f"{stype}_{len(stages) + 1}"
            if sname not in seen:
                seen.add(sname)
                stages.append({
                    "name":   sname,  "type":   stype,
                    "cat":    STAGE_CATEGORY.get(stype, "Transformation"),
                    "sqls":   self._sqls(block),
                    "exprs":  self._exprs(block),
                    "tables": self._tables(block),
                })

        # ── Format B: PXStage/DSStage container with StageType inside ──
        # Most common in DataStage v8/v9/v11.x exports.
        # The block keyword is "PXStage" or "DSStage"; the actual stage
        # type (e.g. "OracleConnectorPX") is inside as StageType "..."
        container_pat = re.compile(
            r'\b(?:PXStage|DSStage|Stage)\b[\s\n]*\{',  re.M)
        for m in container_pat.finditer(raw):
            block_start = m.end()
            block_end   = self._block_end(raw, block_start)
            block       = raw[block_start:block_end]
            stype = self._qval(block, "StageType") or self._qval(block, "Type")
            sname = self._qval(block, "Identifier") or self._qval(block, "Name")
            if not stype or not sname:
                continue
            if sname not in seen:
                seen.add(sname)
                stages.append({
                    "name":   sname,  "type":   stype,
                    "cat":    STAGE_CATEGORY.get(stype, "Unknown"),
                    "sqls":   self._sqls(block),
                    "exprs":  self._exprs(block),
                    "tables": self._tables(block),
                })

        # ── Format C: BEGIN STAGE / END STAGE (legacy keyed blocks) ───
        bs_pat = re.compile(r'BEGIN\s+STAGE\b(.*?)END\s+STAGE\b', re.I | re.DOTALL)
        for m in bs_pat.finditer(raw):
            blk   = m.group(1)
            sname = self._qval(blk, "Identifier") or self._qval(blk, "Name")
            stype = self._qval(blk, "StageType")  or self._qval(blk, "Type") or "Unknown"
            if sname and sname not in seen:
                seen.add(sname)
                stages.append({
                    "name":   sname,  "type":   stype,
                    "cat":    STAGE_CATEGORY.get(stype, "Unknown"),
                    "sqls":   self._sqls(blk),
                    "exprs":  self._exprs(blk),
                    "tables": self._tables(blk),
                })

        # ── Links ──────────────────────────────────────────────────────
        links = [{"src": m.group(1), "tgt": m.group(2)}
                 for m in self._LINK_PAT.finditer(raw)]

        # ── Parameters ────────────────────────────────────────────────
        params = list(set(self._PARAM_PAT.findall(raw)))

        # ── Global table names ─────────────────────────────────────────
        global_tables = list(set(self._TBL_PAT.findall(raw)))

        return self._build(stages, links, params, global_tables, raw, path,
                           job_name, size_kb)

    # ── DSX extraction helpers ─────────────────────────────────────────

    @staticmethod
    def _block_end(text: str, start: int) -> int:
        """Find position of ``}`` closing the ``{`` at *start-1*."""
        depth = 1
        i     = start
        while i < len(text) and depth > 0:
            if text[i] == "{":   depth += 1
            elif text[i] == "}": depth -= 1
            i += 1
        return i

    @staticmethod
    def _qval(text: str, key: str) -> str:
        """Return first quoted value for *key* in *text*, or ''."""
        m = re.search(rf'\b{re.escape(key)}\s+"([^"]*)"', text, re.I)
        return m.group(1).strip() if m else ""

    @staticmethod
    def _sqls(block: str) -> list[str]:
        """Extract SQL strings from a stage block."""
        results: list[str] = []
        for pat in (
            re.compile(r'\bSQLStatement\s+"((?:[^"\\]|\\.)+)"', re.I | re.DOTALL),
            re.compile(r'\bSQL\s+"((?:[^"\\]|\\.)+)"', re.I | re.DOTALL),
        ):
            for m in pat.finditer(block):
                stmt = m.group(1).replace('\\"', '"').strip()
                if len(stmt) > 4:
                    results.append(stmt[:500])
        return results[:5]

    @staticmethod
    def _exprs(block: str) -> list[str]:
        """Extract derivation/expression strings from a stage block."""
        results: list[str] = []
        for pat in (
            re.compile(r'\bDerivation\s+"((?:[^"\\]|\\.)+)"', re.I),
            re.compile(r'\bExpression\s+"((?:[^"\\]|\\.)+)"', re.I),
        ):
            for m in pat.finditer(block):
                ex = m.group(1).replace('\\"', '"').strip()
                if len(ex) > 2:
                    results.append(ex[:300])
        return results[:10]

    @staticmethod
    def _tables(block: str) -> list[str]:
        """Extract table names from a stage block."""
        return [m.group(1).strip()
                for m in re.finditer(r'\bTableName\s+"([^"]+)"', block, re.I)]

    # ── Layer 2b: XML path ─────────────────────────────────────────────

    def _try_xml(self, raw: str, path: Path, job_name: str, size_kb: int) -> ParsedJob:
        try:
            root = ET.fromstring(raw.encode("utf-8"))
            return self._parse_et(root, raw, path, job_name, size_kb)
        except ET.ParseError as exc:
            logger.warning("ET parse failed for %s (%s) — falling back to regex",
                           path.name, exc)
            return self._parse_regex(raw, path, job_name, size_kb)

    def _parse_et(
        self, root, raw: str, path: Path, job_name: str, size_kb: int
    ) -> ParsedJob:
        sql_by:   dict = defaultdict(list)
        expr_by:  dict = defaultdict(list)
        tbl_by:   dict = defaultdict(list)
        params:   list = []
        cur               = None

        for elem in root.iter():
            tag = self._strip_ns(elem.tag)
            att = {self._strip_ns(k): v for k, v in elem.attrib.items()}
            if tag in STAGE_TAGS:
                cur = att.get("name") or att.get("identifier")
            if tag in SQL_TAGS and cur:
                t = (elem.text or "").strip() or att.get("SQLStatement", "").strip()
                if t and len(t) > 4: sql_by[cur].append(t)
            if tag in EXPR_TAGS and cur:
                t = (elem.text or "").strip()
                if not t:
                    t = att.get("derivation", att.get("Derivation", "")).strip()
                if t and len(t) > 2: expr_by[cur].append(t)
            if tag in PARAM_TAGS:
                pname = att.get("name", "")
                if pname: params.append(pname)
            if "TableName" in att and cur:
                tbl_by[cur].append(att["TableName"].strip())
            if tag in ("Job", "DSJob") or att.get("type") == "DSD.Job":
                job_name = att.get("name", job_name)

        stages: list[dict] = []
        seen:   set[str]   = set()
        links:  list[dict] = []

        for elem in root.iter():
            tag = self._strip_ns(elem.tag)
            att = {self._strip_ns(k): v for k, v in elem.attrib.items()}
            if tag in STAGE_TAGS:
                stype = att.get("type") or att.get("stageType") or "Unknown"
                sname = att.get("name") or att.get("identifier") or "unnamed"
                if sname not in seen:
                    seen.add(sname)
                    stages.append({
                        "name": sname, "type": stype,
                        "cat": STAGE_CATEGORY.get(stype, "Unknown"),
                        "sqls": sql_by.get(sname, []),
                        "exprs": expr_by.get(sname, []),
                        "tables": tbl_by.get(sname, []),
                    })
            elif tag in LINK_TAGS:
                src = att.get("sourceStage", att.get("from", ""))
                tgt = att.get("targetStage", att.get("to", ""))
                if src and tgt:
                    links.append({"src": src, "tgt": tgt})

        return self._build(stages, links, params, [], raw, path, job_name, size_kb)

    # ── Layer 3: Regex fallback ────────────────────────────────────────

    def _parse_regex(self, raw: str, path: Path, job_name: str, size_kb: int) -> ParsedJob:
        """Broadest-spectrum extraction; works on any DSX/XML text variant."""
        xml_pat = re.compile(
            r'(?:type="([^"]+)"[^>]*?name="([^"]+)"|name="([^"]+)"[^>]*?type="([^"]+)")',
            re.DOTALL)
        kw_pat  = re.compile(
            r'\b(' + '|'.join(re.escape(s) for s in ALL_KNOWN_STAGE_TYPES) + r')\b')

        stages: list[dict] = []
        seen:   set[str]   = set()

        for m in xml_pat.finditer(raw):
            stype = m.group(1) or m.group(4) or "Unknown"
            sname = m.group(2) or m.group(3) or "unnamed"
            if sname not in seen and stype not in ("Unknown", ""):
                seen.add(sname)
                stages.append({"name": sname, "type": stype,
                               "cat": STAGE_CATEGORY.get(stype, "Unknown"),
                               "sqls": [], "exprs": [], "tables": []})

        if not stages:
            ct: Counter = Counter()
            for m in kw_pat.finditer(raw):
                st = m.group(1)
                sn = f"{st}_{ct[st]+1}"
                ct[st] += 1
                if sn not in seen:
                    seen.add(sn)
                    stages.append({"name": sn, "type": st,
                                   "cat": STAGE_CATEGORY.get(st, "Unknown"),
                                   "sqls": [], "exprs": [], "tables": []})

        sql_pat = re.compile(r'<SQLStatement[^>]*>(.*?)</SQLStatement>', re.DOTALL | re.I)
        sql2    = re.compile(r'\bSQLStatement\s+"((?:[^"\\]|\\.)+)"', re.I)
        all_sql = [m.group(1).strip() for m in sql_pat.finditer(raw)]
        all_sql += [m.group(1).replace('\\"', '"').strip() for m in sql2.finditer(raw)]
        if stages and all_sql:
            stages[0]["sqls"] = all_sql[:5]

        prm = re.compile(r'<(?:DSParameter|parameter)[^>]*?name="([^"]+)"')
        prm2 = re.compile(r'DSParameter\s*\{.*?Identifier\s+"([^"]+)"', re.I | re.DOTALL)
        params = list(set([m.group(1) for m in prm.finditer(raw)] +
                          [m.group(1) for m in prm2.finditer(raw)]))

        tbls = list(set(self._TBL_PAT.findall(raw)))

        return self._build(stages, [], params, tbls, raw, path, job_name, size_kb)

    # ── Common builder ─────────────────────────────────────────────────

    def _build(
        self, stages: list[dict], links: list[dict],
        params: list[str], extra_tables: list[str],
        raw: str, path: Path, job_name: str, size_kb: int,
    ) -> ParsedJob:
        """Assemble a ParsedJob from extracted stage/link/param data."""
        stage_ct  = Counter(s["type"] for s in stages)
        all_sql   = [sq for s in stages for sq in s.get("sqls",  [])]
        all_exprs = [ex for s in stages for ex in s.get("exprs", [])]
        all_tbls  = [tb for s in stages for tb in s.get("tables",[])]
        all_tbls.extend(extra_tables)

        for sql in all_sql:
            for m in re.finditer(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql, re.I):
                all_tbls.append(m.group(1).lower())

        sql_m  = self._sql.analyze(all_sql)
        expr_m = self._expr.analyze(all_exprs)

        type_set = set(stage_ct.keys())
        flags    = {
            flag: bool(type_set & types)
            for flag, types in STAGE_FLAGS.items()
        }
        if expr_m["total_expressions"] > 0:
            flags["has_custom_code"] = True

        raw_u = raw.upper()
        has_ebcdic = "EBCDIC" in raw_u

        # Source / target topology from link graph
        outgoing = {lk["src"] for lk in links}
        incoming = {lk["tgt"] for lk in links}
        src_stages  = {s["name"] for s in stages if s["name"] not in incoming
                       and s["type"] in CONNECTOR_STAGES}
        sink_stages = {s["name"] for s in stages if s["name"] not in outgoing
                       and s["type"] in CONNECTOR_STAGES}

        src_tbls = list(set(
            t for s in stages if s["name"] in src_stages
            for t in s.get("tables", [])
        ))
        tgt_tbls = list(set(
            t for s in stages if s["name"] in sink_stages
            for t in s.get("tables", [])
        ))
        # Supplement from global table names and SQL-extracted tables
        all_tbls_set = list(set(src_tbls + all_tbls))[:30]

        # Build LLM context (section headers kept for downstream prompt quality)
        lines = [
            f"=== DATASTAGE JOB: {job_name} ===",
            f"File: {path.name}  Size: {size_kb}KB",
            "",
            "--- STAGE INVENTORY ---",
            f"Total stages : {len(stages)}",
            f"Total links  : {len(links)}",
            "Stage types:",
        ]
        for st, cnt in sorted(stage_ct.items(), key=lambda x: -x[1])[:15]:
            lines.append(f"  {st}: {cnt}")
        lines += [
            "",
            "--- SQL METRICS ---",
            f"Join count      : {sql_m.get('join_count',0)}",
            f"Has CTEs        : {sql_m.get('has_cte',False)}",
            f"Has window funcs: {sql_m.get('has_window_functions',False)}",
            f"Subquery depth  : {sql_m.get('subquery_depth',0)}",
            "",
            "--- FLAGS ---",
        ]
        for k, v in sorted(flags.items()):
            lines.append(f"  {k}: {v}")
        if all_tbls_set:
            lines.append(f"\nTables: {', '.join(all_tbls_set[:15])}")
        if params:
            lines.append(f"Parameters: {', '.join(params[:10])}")
        llm_ctx = "\n".join(lines)

        # Analyst notes
        notes: list[str] = []
        if flags.get("has_cdc"):
            notes.append("CDC pattern: ChangeCapture+ChangeApply detected")
        if flags.get("has_scd"):
            notes.append("SCD: SCDStage or DimensionStage present")
        if expr_m.get("has_routine_calls"):
            notes.append(f"External BASIC routines: {', '.join(expr_m.get('routine_names', []))}")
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
            source_objects     = all_tbls_set[:20],
            target_objects     = tgt_tbls[:10],
            parameters         = list(set(params))[:20],
            sql_snippets       = all_sql[:20],
            expressions        = all_exprs[:20],
            has_custom_code    = flags.get("has_custom_code", False),
            has_cdc            = flags.get("has_cdc", False),
            has_scd            = flags.get("has_scd", False),
            has_streaming      = flags.get("has_streaming", False),
            has_parallel       = flags.get("has_parallel", False),
            has_conditional    = flags.get("has_conditional", False),
            has_aggregation    = flags.get("has_aggregation", False),
            has_error_handling = flags.get("has_error_handling", False),
            has_external_calls = flags.get("has_external_calls", False),
            tech_notes         = notes,
            llm_context        = llm_ctx,
            raw_excerpt        = raw[:2500],
        )

    @staticmethod
    def _strip_ns(tag: str) -> str:
        """Strip XML namespace from tag."""
        return tag.split("}")[-1] if "}" in tag else tag
