"""
================================================================================
sql_to_pyspark_production.py
================================================================================
Production-grade SQL Server → PySpark translator.

Handles:
  - Multiple CTE blocks in a single SQL script
  - Multiple intermediate SELECTs (SELECT INTO #temp, INSERT, etc.)
  - Temp table (#temp) cross-statement dependency tracking
  - Nested / correlated subquery dependency detection
  - Deep CASE WHEN semantic analysis
  - Multi-level aggregation chain detection
  - Window function frame spec extraction
  - Per-CTE Claude Sonnet translation with dependency context
  - Static PySpark validation of generated code
  - Full output assembly into a single runnable .py file

Usage:
    pip install anthropic sqlglot networkx

    export ANTHROPIC_API_KEY=sk-...

    python sql_to_pyspark_production.py \
        --sql_file  complex_query.sql  \
        --output    output_pyspark.py  \
        [--model    claude-sonnet-4-6] \
        [--dry_run]                    \
        [--verbose]

================================================================================
"""

from __future__ import annotations

import os
import re
import sys
import json
import time
import logging
import argparse
import textwrap
import traceback
from copy import deepcopy
from dataclasses import dataclass, field
from collections import defaultdict, deque
from typing import Dict, List, Optional, Set, Tuple, Any

# ── optional sqlglot (graceful degradation if missing) ────────────────────────
try:
    import sqlglot
    import sqlglot.expressions as exp
    SQLGLOT_AVAILABLE = True
except ImportError:
    SQLGLOT_AVAILABLE = False

# ── optional networkx ─────────────────────────────────────────────────────────
try:
    import networkx as nx
    NETWORKX_AVAILABLE = True
except ImportError:
    NETWORKX_AVAILABLE = False

try:
    import anthropic
    ANTHROPIC_AVAILABLE = True
except ImportError:
    ANTHROPIC_AVAILABLE = False

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
LOG_FORMAT = "%(asctime)s  %(levelname)-8s  %(name)s  │  %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, datefmt="%H:%M:%S")
log = logging.getLogger("sql2pyspark")


# ─────────────────────────────────────────────────────────────────────────────
# Data structures
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class SqlBlock:
    """One logical statement block extracted from the raw SQL script."""
    index:       int
    raw_sql:     str
    block_type:  str          # CTE_BLOCK | SELECT_INTO_TEMP | PLAIN_SELECT | INSERT | DDL | UNKNOWN
    cte_names:   List[str]    = field(default_factory=list)
    temp_tables_written: List[str] = field(default_factory=list)
    temp_tables_read:    List[str] = field(default_factory=list)


@dataclass
class CTENode:
    """Single CTE unit with full metadata for translation."""
    name:            str
    sql:             str
    block_index:     int                # which SqlBlock it came from
    depends_on:      List[str]          = field(default_factory=list)   # CTE names
    temp_deps:       List[str]          = field(default_factory=list)   # #temp table names
    block_deps:      List[int]          = field(default_factory=list)   # SqlBlock indexes
    operations:      List[str]          = field(default_factory=list)
    case_analysis:   List[Dict]         = field(default_factory=list)
    agg_chain:       bool               = False    # re-aggregates another agg CTE
    window_specs:    List[Dict]         = field(default_factory=list)
    generated_code:  Optional[str]      = None
    translation_ok:  bool               = False
    warnings:        List[str]          = field(default_factory=list)


@dataclass
class FinalSelect:
    """Represents one final / intermediate SELECT in the script."""
    block_index:    int
    sql:            str
    cte_refs:       List[str]           = field(default_factory=list)
    temp_refs:      List[str]           = field(default_factory=list)
    generated_code: Optional[str]       = None


@dataclass
class TranslationPlan:
    """Complete translation plan before any Claude calls."""
    blocks:          List[SqlBlock]     = field(default_factory=list)
    cte_nodes:       Dict[str, CTENode] = field(default_factory=dict)
    final_selects:   List[FinalSelect]  = field(default_factory=list)
    topo_order:      List[str]          = field(default_factory=list)   # CTE names in exec order
    agg_chains:      List[Dict]         = field(default_factory=list)
    multi_select:    bool               = False   # script has >1 final SELECT


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — Script splitter
# ─────────────────────────────────────────────────────────────────────────────

class ScriptSplitter:
    """
    Splits a raw SQL Server script into ordered logical blocks.

    Handles:
      - GO batch separators
      - Semicolon-terminated statements
      - Multi-statement scripts without explicit terminators
      - Preserves block order for dependency tracking
    """

    # Patterns that signal the START of a new statement
    STATEMENT_STARTERS = re.compile(
        r"^\s*(WITH|SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|EXEC|EXECUTE|"
        r"IF|WHILE|BEGIN|DECLARE|SET|PRINT|USE|MERGE)\b",
        re.IGNORECASE | re.MULTILINE,
    )

    def split(self, raw_sql: str) -> List[str]:
        """Return list of raw SQL statement strings in execution order."""
        sql = self._strip_comments(raw_sql)

        # ── GO batch separator (most reliable) ───────────────────────────────
        if re.search(r"^\s*GO\s*$", sql, re.MULTILINE | re.IGNORECASE):
            blocks = re.split(r"^\s*GO\s*$", sql, flags=re.MULTILINE | re.IGNORECASE)
            return [b.strip() for b in blocks if b.strip()]

        # ── Semicolon-delimited (respecting parenthesis depth) ───────────────
        if sql.count(";") > 1:
            return self._split_on_semicolons(sql)

        # ── Heuristic: split on statement-starting keywords at column 0 ──────
        return self._split_on_keywords(sql)

    def _strip_comments(self, sql: str) -> str:
        """Remove block and inline comments while preserving line structure."""
        # Block comments
        sql = re.sub(r"/\*.*?\*/", lambda m: "\n" * m.group().count("\n"), sql, flags=re.DOTALL)
        # Inline comments (keep the newline)
        sql = re.sub(r"--[^\n]*", "", sql)
        return sql

    def _split_on_semicolons(self, sql: str) -> List[str]:
        blocks, current, depth = [], [], 0
        for line in sql.split("\n"):
            depth += line.count("(") - line.count(")")
            current.append(line)
            if ";" in line and depth <= 0:
                blocks.append("\n".join(current).strip())
                current = []
        if current:
            blocks.append("\n".join(current).strip())
        return [b for b in blocks if b.strip()]

    def _split_on_keywords(self, sql: str) -> List[str]:
        """Split at known statement-starting keywords appearing at low indent."""
        lines = sql.split("\n")
        blocks, current, depth = [], [], 0

        for line in lines:
            stripped = line.strip().upper()
            depth += line.count("(") - line.count(")")

            is_starter = (
                depth <= 0
                and current          # something already accumulated
                and self.STATEMENT_STARTERS.match(line)
                and not stripped.startswith("(")
                # Don't split inside a WITH...AS block
                and not any(
                    re.match(r"^\s*WITH\b", l, re.IGNORECASE)
                    for l in current[-5:]
                    if l.strip()
                )
            )

            if is_starter:
                blocks.append("\n".join(current).strip())
                current = [line]
            else:
                current.append(line)

        if current:
            blocks.append("\n".join(current).strip())
        return [b for b in blocks if b.strip()]


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — Block classifier
# ─────────────────────────────────────────────────────────────────────────────

class BlockClassifier:
    """
    Classifies each SQL block and extracts temp table read/write info.
    """

    def classify(self, raw_block: str) -> Tuple[str, List[str], List[str]]:
        """
        Returns:
            block_type         : string label
            temp_tables_written: #temp tables created by this block
            temp_tables_read   : #temp tables read by this block
        """
        s = raw_block.strip()
        su = s.upper()

        written = self._find_temp_tables_written(s)
        read    = self._find_temp_tables_read(s)

        if re.match(r"\s*WITH\b", s, re.IGNORECASE):
            block_type = "CTE_BLOCK"
        elif re.search(r"\bSELECT\b.+\bINTO\s+#", s, re.IGNORECASE | re.DOTALL):
            block_type = "SELECT_INTO_TEMP"
        elif re.match(r"\s*INSERT\b", s, re.IGNORECASE):
            block_type = "INSERT"
        elif re.match(r"\s*(CREATE|DROP|ALTER)\b", s, re.IGNORECASE):
            block_type = "DDL"
        elif re.match(r"\s*(DECLARE|SET)\b", s, re.IGNORECASE):
            block_type = "VARIABLE_DECL"
        elif re.match(r"\s*SELECT\b", s, re.IGNORECASE):
            block_type = "PLAIN_SELECT"
        else:
            block_type = "UNKNOWN"

        return block_type, written, read

    def _find_temp_tables_written(self, sql: str) -> List[str]:
        patterns = [
            r"INTO\s+(#\w+)",                          # SELECT INTO
            r"CREATE\s+(?:TABLE\s+)?(#\w+)",           # CREATE TABLE #t
        ]
        found = []
        for p in patterns:
            found.extend(re.findall(p, sql, re.IGNORECASE))
        return list({t.lower() for t in found})

    def _find_temp_tables_read(self, sql: str) -> List[str]:
        patterns = [
            r"(?:FROM|JOIN)\s+(#\w+)",
            r"(?:UPDATE|DELETE)\s+(#\w+)",
        ]
        found = []
        for p in patterns:
            found.extend(re.findall(p, sql, re.IGNORECASE))
        return list({t.lower() for t in found})


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — CTE extractor  (sqlglot AST + manual fallback)
# ─────────────────────────────────────────────────────────────────────────────

class CTEExtractor:
    """
    Extracts individual CTEs and the final SELECT from a CTE_BLOCK.
    Uses sqlglot AST when available; falls back to regex depth-tracking parser.
    """

    def extract(self, cte_block_sql: str) -> Tuple[Dict[str, str], str]:
        """
        Returns:
            cte_map   : {cte_name: cte_body_sql}
            final_sql : the final SELECT text
        """
        if SQLGLOT_AVAILABLE:
            try:
                return self._extract_via_sqlglot(cte_block_sql)
            except Exception as e:
                log.warning("sqlglot extraction failed (%s) — falling back to regex parser", e)

        return self._extract_via_regex(cte_block_sql)

    # ── sqlglot path ──────────────────────────────────────────────────────────

    def _extract_via_sqlglot(self, sql: str) -> Tuple[Dict[str, str], str]:
        # Transpile SQL Server → generic to normalise dialect
        normalised = sqlglot.transpile(sql, read="tsql", write="spark", error_level=sqlglot.ErrorLevel.WARN)
        ast = sqlglot.parse_one(normalised[0] if normalised else sql, read="spark")

        cte_map: Dict[str, str] = {}
        for cte in ast.find_all(exp.CTE):
            name = cte.alias
            body = cte.this
            cte_map[name] = body.sql(dialect="spark")

        # Final SELECT is everything after the CTEs — strip the WITH block
        final_match = re.search(
            r"\)\s*(?:,\s*\w+\s+AS\s*\(.*?\)\s*)*(?:SELECT|INSERT|MERGE)",
            sql, re.IGNORECASE | re.DOTALL
        )
        # Simple fallback: last SELECT in the block
        final_sql = self._extract_final_select(sql, set(cte_map.keys()))
        return cte_map, final_sql

    # ── regex fallback path ────────────────────────────────────────────────────

    def _extract_via_regex(self, sql: str) -> Tuple[Dict[str, str], str]:
        # Strip comments
        sql_nc = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
        sql_nc = re.sub(r"--[^\n]*", "", sql_nc)

        with_match = re.search(r"\bWITH\b", sql_nc, re.IGNORECASE)
        if not with_match:
            return {}, sql

        body = sql_nc[with_match.end():].strip()
        cte_map: Dict[str, str] = {}

        while True:
            name_match = re.match(r"(\w+)\s+AS\s*\(", body, re.IGNORECASE)
            if not name_match:
                break

            cte_name   = name_match.group(1)
            open_paren = name_match.end() - 1
            depth, pos = 0, open_paren

            while pos < len(body):
                if   body[pos] == "(": depth += 1
                elif body[pos] == ")":
                    depth -= 1
                    if depth == 0:
                        break
                pos += 1

            cte_map[cte_name] = body[open_paren + 1: pos].strip()
            remainder = body[pos + 1:].strip()
            if remainder.startswith(","):
                remainder = remainder[1:].strip()

            if re.match(r"\b(SELECT|INSERT|MERGE|UPDATE|DELETE)\b", remainder, re.IGNORECASE):
                body = remainder
                break
            body = remainder

        return cte_map, body.strip()

    def _extract_final_select(self, full_sql: str, cte_names: Set[str]) -> str:
        """
        Heuristic: find the SELECT that is NOT inside a CTE definition.
        Works by stripping all CTE bodies and returning what remains.
        """
        sql_nc = re.sub(r"/\*.*?\*/", " ", full_sql, flags=re.DOTALL)
        sql_nc = re.sub(r"--[^\n]*", "", sql_nc)

        with_pos = sql_nc.upper().find("WITH")
        if with_pos == -1:
            return full_sql.strip()

        body = sql_nc[with_pos + 4:].strip()

        # Skip past all CTEs
        while True:
            name_match = re.match(r"\w+\s+AS\s*\(", body, re.IGNORECASE)
            if not name_match:
                break
            open_paren = name_match.end() - 1
            depth, pos = 0, open_paren
            while pos < len(body):
                if   body[pos] == "(": depth += 1
                elif body[pos] == ")":
                    depth -= 1
                    if depth == 0: break
                pos += 1
            remainder = body[pos + 1:].strip()
            if remainder.startswith(","):
                remainder = remainder[1:].strip()
            if re.match(r"\b(SELECT|INSERT|MERGE)\b", remainder, re.IGNORECASE):
                return remainder.strip()
            body = remainder

        return body.strip()


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — Dependency analyser
# ─────────────────────────────────────────────────────────────────────────────

class DependencyAnalyser:
    """
    Finds dependencies between CTEs including:
      - Direct FROM / JOIN references
      - Correlated subquery references (the sqlglot blind spot)
      - Lateral / APPLY references
    """

    def find_dependencies(
        self,
        cte_sql: str,
        known_cte_names: Set[str],
        self_name: str,
    ) -> List[str]:
        deps: Set[str] = set()

        # ── AST-level (sqlglot) ───────────────────────────────────────────────
        if SQLGLOT_AVAILABLE:
            deps.update(self._ast_deps(cte_sql, known_cte_names, self_name))

        # ── Regex sweep (catches correlated subqueries & APPLY) ───────────────
        deps.update(self._regex_deps(cte_sql, known_cte_names, self_name))

        return sorted(deps - {self_name})

    def _ast_deps(
        self, sql: str, known: Set[str], self_name: str
    ) -> Set[str]:
        found: Set[str] = set()
        try:
            # Try spark dialect first; fall back to tsql
            for dialect in ("spark", "tsql"):
                try:
                    ast = sqlglot.parse_one(sql, read=dialect)
                    break
                except Exception:
                    ast = None

            if ast is None:
                return found

            # Walk ALL table references, including inside subqueries
            for table in ast.find_all(exp.Table):
                name = table.name.lower()
                for k in known:
                    if k.lower() == name and k != self_name:
                        found.add(k)

        except Exception as e:
            log.debug("AST dependency walk failed for %s: %s", self_name, e)
        return found

    def _regex_deps(
        self, sql: str, known: Set[str], self_name: str
    ) -> Set[str]:
        """
        Regex sweep — catches cases the AST misses:
          - correlated subqueries: WHERE x IN (SELECT ... FROM cte_a ...)
          - CROSS/OUTER APPLY referencing a CTE
          - EXISTS subqueries
        """
        found: Set[str] = set()
        for name in known:
            if name == self_name:
                continue
            # Word-boundary match; name must appear as a SQL identifier
            pattern = rf"(?<!['\"\w]){re.escape(name)}(?!['\"\w])"
            if re.search(pattern, sql, re.IGNORECASE):
                found.add(name)
        return found


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5 — CASE WHEN semantic analyser
# ─────────────────────────────────────────────────────────────────────────────

class CaseWhenAnalyser:
    """
    Extracts semantic metadata from CASE WHEN expressions.
    Runs both via sqlglot AST walk and regex for completeness.
    """

    SQL_SERVER_DATE_FNS = {"DATEDIFF", "DATEADD", "DATEPART", "DATENAME",
                           "YEAR", "MONTH", "DAY", "GETDATE", "EOMONTH"}
    SQL_SERVER_STRING_FNS = {"CHARINDEX", "SUBSTRING", "LEN", "LTRIM", "RTRIM",
                              "FORMAT", "REPLACE", "STUFF", "PATINDEX"}

    def analyse(self, cte_sql: str, cte_name: str) -> List[Dict]:
        """Return a list of CASE WHEN analyses found in this CTE."""
        analyses = []

        if SQLGLOT_AVAILABLE:
            try:
                ast = sqlglot.parse_one(cte_sql, read="tsql",
                                        error_level=sqlglot.ErrorLevel.WARN)
                for idx, case_node in enumerate(ast.find_all(exp.Case)):
                    a = self._analyse_ast_node(case_node, idx, cte_name)
                    analyses.append(a)
                return analyses
            except Exception:
                pass

        # Regex fallback — count and classify CASE WHEN blocks
        return self._analyse_via_regex(cte_sql, cte_name)

    def _analyse_ast_node(self, node: Any, idx: int, cte_name: str) -> Dict:
        info: Dict[str, Any] = {
            "case_index":            idx,
            "cte_name":              cte_name,
            "branches":              len(node.args.get("ifs", [])),
            "contains_subquery":     False,
            "contains_window":       False,
            "contains_date_fn":      False,
            "contains_string_fn":    False,
            "contains_aggregation":  False,
            "contains_exists":       False,
            "output_type":           "categorical",
            "translation_hints":     [],
        }

        for child in node.walk():
            t = type(child)
            if t == exp.Select:
                info["contains_subquery"] = True
            if t == exp.Window:
                info["contains_window"] = True
            if t == exp.Exists:
                info["contains_exists"] = True
            if t in (exp.Sum, exp.Avg, exp.Count, exp.Max, exp.Min):
                info["contains_aggregation"] = True
            if t == exp.Anonymous:
                fn = child.name.upper()
                if fn in self.SQL_SERVER_DATE_FNS:
                    info["contains_date_fn"] = True
                if fn in self.SQL_SERVER_STRING_FNS:
                    info["contains_string_fn"] = True
            if t in (exp.DateAdd, exp.DateDiff, exp.TsOrDsToDate, exp.TimeToTime):
                info["contains_date_fn"] = True

        # Infer numeric vs categorical output
        then_vals = [iff.args.get("true") for iff in node.args.get("ifs", [])]
        if all(isinstance(v, exp.Literal) and v.is_number for v in then_vals if v):
            info["output_type"] = "numeric"

        # Populate translation hints
        if info["contains_subquery"]:
            info["translation_hints"].append(
                "EXISTS/IN subquery in CASE → rewrite as LEFT SEMI JOIN or broadcast join before when()"
            )
        if info["contains_window"]:
            info["translation_hints"].append(
                "Window function inside CASE → compute window col first with withColumn(), then use it in when()"
            )
        if info["contains_date_fn"]:
            info["translation_hints"].append(
                "Date function in CASE → use datediff()/date_add() — NOTE: PySpark datediff() arg order is reversed vs SQL Server"
            )
        if info["contains_aggregation"]:
            info["translation_hints"].append(
                "Aggregate inside CASE → this must be inside a groupBy().agg() block, not a withColumn()"
            )
        return info

    def _analyse_via_regex(self, sql: str, cte_name: str) -> List[Dict]:
        """Lightweight regex fallback when sqlglot not available."""
        analyses = []
        for idx, match in enumerate(re.finditer(r"\bCASE\b", sql, re.IGNORECASE)):
            info = {
                "case_index": idx,
                "cte_name":   cte_name,
                "contains_subquery":    bool(re.search(r"\bEXISTS\s*\(|\bIN\s*\(\s*SELECT", sql, re.IGNORECASE)),
                "contains_window":      bool(re.search(r"\bOVER\s*\(", sql, re.IGNORECASE)),
                "contains_date_fn":     bool(re.search(r"\b(DATEDIFF|DATEADD|DATEPART|GETDATE)\s*\(", sql, re.IGNORECASE)),
                "contains_aggregation": bool(re.search(r"\b(SUM|AVG|COUNT|MAX|MIN)\s*\(", sql, re.IGNORECASE)),
                "contains_exists":      bool(re.search(r"\bEXISTS\s*\(", sql, re.IGNORECASE)),
                "branches":             sql.upper().count("WHEN"),
                "output_type":          "categorical",
                "translation_hints":    [],
            }
            analyses.append(info)
            break   # one summary per CTE for regex path
        return analyses


# ─────────────────────────────────────────────────────────────────────────────
# STEP 6 — Operation classifier
# ─────────────────────────────────────────────────────────────────────────────

class OperationClassifier:
    """
    Classifies all SQL operations present in a CTE body.
    Drives targeted context in the Claude prompt.
    """

    CHECKS: List[Tuple[str, str]] = [
        ("window_function",         r"\bOVER\s*\("),
        ("aggregation",             r"\bGROUP\s+BY\b"),
        ("multi_level_agg",         r"GROUP\s+BY.+GROUP\s+BY"),       # nested groupings
        ("join",                    r"\b(INNER|LEFT|RIGHT|FULL|CROSS)\s+JOIN\b|\bJOIN\b"),
        ("left_join",               r"\bLEFT\s+(OUTER\s+)?JOIN\b"),
        ("cross_apply",             r"\b(CROSS|OUTER)\s+APPLY\b"),
        ("subquery_in_from",        r"\bFROM\s*\("),
        ("correlated_subquery",     r"\(\s*SELECT\b.+\bWHERE\b.+\b(=|IN)\s*\w+\.\w+"),
        ("exists_subquery",         r"\bEXISTS\s*\(\s*SELECT\b"),
        ("case_when",               r"\bCASE\s+WHEN\b"),
        ("nested_case",             r"\bCASE\b.+\bCASE\b"),
        ("union",                   r"\bUNION\b"),
        ("union_all",               r"\bUNION\s+ALL\b"),
        ("distinct",                r"\bSELECT\s+DISTINCT\b"),
        ("top_n",                   r"\bSELECT\s+TOP\s+\d+\b"),
        ("pivot",                   r"\bPIVOT\b"),
        ("unpivot",                 r"\bUNPIVOT\b"),
        ("analytical_rank",         r"\b(ROW_NUMBER|RANK|DENSE_RANK|NTILE)\s*\("),
        ("analytical_offset",       r"\b(LAG|LEAD|FIRST_VALUE|LAST_VALUE)\s*\("),
        ("analytical_distribution", r"\b(PERCENT_RANK|CUME_DIST)\s*\("),
        ("running_total",           r"\bROWS\s+BETWEEN\b"),
        ("range_window",            r"\bRANGE\s+BETWEEN\b"),
        ("date_arithmetic",         r"\b(DATEADD|DATEDIFF|DATEPART|DATENAME|EOMONTH)\s*\("),
        ("date_trunc",              r"\b(CAST\s*\(.+AS\s+DATE\)|CONVERT\s*\(\s*DATE)"),
        ("string_agg",              r"\bSTRING_AGG\s*\("),
        ("json_ops",                r"\b(JSON_VALUE|JSON_QUERY|OPENJSON|FOR\s+JSON)\b"),
        ("xml_ops",                 r"\b(FOR\s+XML|XML_VALUE)\b"),
        ("cte_recursive",           r"\bWITH\s+\w+\s+AS\s*\(.*\bUNION\b.*\bSELECT\b"),
        ("coalesce_isnull",         r"\b(COALESCE|ISNULL|NULLIF)\s*\("),
        ("string_functions",        r"\b(CHARINDEX|SUBSTRING|LEN|REPLACE|STUFF|FORMAT)\s*\("),
        ("math_functions",          r"\b(ABS|CEILING|FLOOR|ROUND|SQRT|POWER|LOG|EXP)\s*\("),
        ("type_cast",               r"\bCAST\s*\(|\bCONVERT\s*\("),
        ("having_clause",           r"\bHAVING\b"),
        ("order_by",                r"\bORDER\s+BY\b"),
        ("select_into",             r"\bSELECT\b.+\bINTO\s+#"),
    ]

    def classify(self, cte_sql: str) -> List[str]:
        ops = [op for op, pat in self.CHECKS if re.search(pat, cte_sql, re.IGNORECASE | re.DOTALL)]
        return ops if ops else ["simple_select"]


# ─────────────────────────────────────────────────────────────────────────────
# STEP 7 — Window spec extractor
# ─────────────────────────────────────────────────────────────────────────────

class WindowSpecExtractor:
    """Extracts OVER() clause specs — critical for correct PySpark Window translation."""

    OVER_PATTERN = re.compile(
        r"(\w+)\s*\([^)]*\)\s+OVER\s*\(\s*"
        r"(?:PARTITION\s+BY\s+(?P<partition>[^)]+?))?\s*"
        r"(?:ORDER\s+BY\s+(?P<order>[^)]+?))?\s*"
        r"(?P<frame>ROWS|RANGE)?\s*"
        r"(?:BETWEEN\s+(?P<frame_start>[^A]+?)\s+AND\s+(?P<frame_end>[^)]+?))?\s*"
        r"\)",
        re.IGNORECASE | re.DOTALL,
    )

    def extract(self, cte_sql: str) -> List[Dict]:
        specs = []
        for m in self.OVER_PATTERN.finditer(cte_sql):
            specs.append({
                "function":    m.group(1),
                "partition_by": self._clean(m.group("partition")),
                "order_by":    self._clean(m.group("order")),
                "frame_type":  m.group("frame"),
                "frame_start": self._clean(m.group("frame_start")),
                "frame_end":   self._clean(m.group("frame_end")),
                "pyspark_hint": self._to_pyspark_hint(m),
            })
        return specs

    def _clean(self, val: Optional[str]) -> Optional[str]:
        if val is None:
            return None
        return re.sub(r"\s+", " ", val).strip()

    def _to_pyspark_hint(self, m: re.Match) -> str:
        parts = ["Window"]
        if m.group("partition"):
            cols = [c.strip() for c in m.group("partition").split(",")]
            parts.append(f".partitionBy({', '.join(repr(c) for c in cols)})")
        if m.group("order"):
            cols = [c.strip() for c in m.group("order").split(",")]
            parts.append(f".orderBy({', '.join(repr(c) for c in cols)})")

        frame_type  = m.group("frame")  or ""
        frame_start = (m.group("frame_start") or "").upper()
        frame_end   = (m.group("frame_end")   or "").upper()

        if frame_type and frame_start:
            start_expr = self._frame_boundary(frame_start)
            end_expr   = self._frame_boundary(frame_end)
            if frame_type.upper() == "ROWS":
                parts.append(f".rowsBetween({start_expr}, {end_expr})")
            else:
                parts.append(f".rangeBetween({start_expr}, {end_expr})")

        return "".join(parts)

    def _frame_boundary(self, val: str) -> str:
        v = val.strip().upper()
        if "UNBOUNDED PRECEDING" in v: return "Window.unboundedPreceding"
        if "UNBOUNDED FOLLOWING" in v: return "Window.unboundedFollowing"
        if "CURRENT ROW"         in v: return "Window.currentRow"
        # Numeric offset e.g. "6 PRECEDING"
        num_match = re.search(r"(\d+)\s+PRECEDING", v)
        if num_match: return f"-{num_match.group(1)}"
        num_match = re.search(r"(\d+)\s+FOLLOWING", v)
        if num_match: return num_match.group(1)
        return "0"


# ─────────────────────────────────────────────────────────────────────────────
# STEP 8 — Aggregation chain detector
# ─────────────────────────────────────────────────────────────────────────────

class AggChainDetector:
    """
    Finds CTEs that re-aggregate the output of another aggregating CTE.
    These need special attention in PySpark: the inner CTE's output schema
    must be complete before the outer can reference it.
    """

    def detect(
        self,
        nodes: Dict[str, CTENode],
        dep_graph: Dict[str, List[str]],
    ) -> List[Dict]:
        agg_ctes = {name for name, node in nodes.items() if "aggregation" in node.operations}
        chains   = []
        for name in agg_ctes:
            for dep in dep_graph.get(name, []):
                if dep in agg_ctes:
                    chains.append({
                        "outer": name,
                        "inner": dep,
                        "warning": (
                            f"'{name}' re-aggregates '{dep}'. "
                            f"Ensure all columns used by '{name}' are present "
                            f"in the PySpark output of '{dep}' before translating '{name}'."
                        ),
                    })
                    nodes[name].agg_chain = True
        return chains


# ─────────────────────────────────────────────────────────────────────────────
# STEP 9 — Topological sort (with networkx or built-in fallback)
# ─────────────────────────────────────────────────────────────────────────────

class TopologicalSorter:

    def sort(self, dep_graph: Dict[str, List[str]]) -> List[str]:
        all_nodes = list(dep_graph.keys())
        if NETWORKX_AVAILABLE:
            return self._nx_sort(dep_graph, all_nodes)
        return self._kahn_sort(dep_graph, all_nodes)

    def _nx_sort(self, dep_graph: Dict[str, List[str]], nodes: List[str]) -> List[str]:
        G = nx.DiGraph()
        for node in nodes:
            G.add_node(node)
            for dep in dep_graph[node]:
                if dep in dep_graph:
                    G.add_edge(dep, node)   # dep must precede node
        if not nx.is_directed_acyclic_graph(G):
            cycles = list(nx.find_cycle(G))
            raise ValueError(f"Circular CTE dependency: {cycles}")
        return list(nx.topological_sort(G))

    def _kahn_sort(self, dep_graph: Dict[str, List[str]], nodes: List[str]) -> List[str]:
        in_degree = defaultdict(int)
        reverse   = defaultdict(list)
        for node in nodes:
            in_degree.setdefault(node, 0)
            for dep in dep_graph.get(node, []):
                in_degree[node] += 1
                reverse[dep].append(node)

        queue  = deque(n for n in nodes if in_degree[n] == 0)
        result = []
        while queue:
            n = queue.popleft()
            result.append(n)
            for successor in reverse[n]:
                in_degree[successor] -= 1
                if in_degree[successor] == 0:
                    queue.append(successor)

        if len(result) != len(nodes):
            raise ValueError("Circular dependency detected — topological sort failed")
        return result


# ─────────────────────────────────────────────────────────────────────────────
# STEP 10 — Plan builder (orchestrates steps 1–9)
# ─────────────────────────────────────────────────────────────────────────────

class PlanBuilder:
    """
    Builds the complete TranslationPlan from raw SQL.
    No Claude calls — pure analysis.
    """

    def __init__(self):
        self.splitter      = ScriptSplitter()
        self.classifier    = BlockClassifier()
        self.extractor     = CTEExtractor()
        self.dep_analyser  = DependencyAnalyser()
        self.case_analyser = CaseWhenAnalyser()
        self.op_classifier = OperationClassifier()
        self.win_extractor = WindowSpecExtractor()
        self.agg_detector  = AggChainDetector()
        self.topo_sorter   = TopologicalSorter()

    def build(self, raw_sql: str) -> TranslationPlan:
        plan = TranslationPlan()

        # 1. Split raw SQL into execution blocks
        raw_blocks = self.splitter.split(raw_sql)
        log.info("Script split into %d blocks", len(raw_blocks))

        # 2. Classify each block
        for idx, raw in enumerate(raw_blocks):
            block_type, written, read = self.classifier.classify(raw)
            block = SqlBlock(
                index=idx,
                raw_sql=raw,
                block_type=block_type,
                temp_tables_written=written,
                temp_tables_read=read,
            )
            plan.blocks.append(block)
            log.debug("Block %d: %s  (writes=%s  reads=%s)", idx, block_type, written, read)

        # 3. Build temp table index  (#name → block that wrote it)
        temp_written_by: Dict[str, int] = {}
        for block in plan.blocks:
            for t in block.temp_tables_written:
                temp_written_by[t] = block.index

        # 4. Extract CTEs from CTE_BLOCK and SELECT_INTO_TEMP blocks
        all_cte_names: Set[str] = set()

        for block in plan.blocks:
            if block.block_type not in ("CTE_BLOCK", "SELECT_INTO_TEMP", "PLAIN_SELECT"):
                continue

            cte_map, final_sql = self.extractor.extract(block.raw_sql)
            block.cte_names = list(cte_map.keys())
            all_cte_names.update(cte_map.keys())

            for cte_name, cte_sql in cte_map.items():
                node = CTENode(
                    name=cte_name,
                    sql=cte_sql,
                    block_index=block.index,
                )
                plan.cte_nodes[cte_name] = node

            if final_sql.strip():
                plan.final_selects.append(FinalSelect(
                    block_index=block.index,
                    sql=final_sql,
                ))

        log.info("Total CTEs extracted: %d", len(plan.cte_nodes))
        plan.multi_select = len(plan.final_selects) > 1
        if plan.multi_select:
            log.warning("Script has %d final SELECTs — will translate each separately",
                        len(plan.final_selects))

        # 5. For each CTE, find dependencies and classify operations
        dep_graph: Dict[str, List[str]] = {}

        for name, node in plan.cte_nodes.items():
            # CTE → CTE deps
            cte_deps  = self.dep_analyser.find_dependencies(
                node.sql, all_cte_names, name
            )
            node.depends_on = cte_deps
            dep_graph[name] = cte_deps

            # CTE → #temp deps  (via block lineage)
            for temp in plan.blocks[node.block_index].temp_tables_read:
                if temp in temp_written_by:
                    node.temp_deps.append(temp)
                    node.block_deps.append(temp_written_by[temp])

            # Operations
            node.operations = self.op_classifier.classify(node.sql)

            # CASE WHEN analysis
            node.case_analysis = self.case_analyser.analyse(node.sql, name)

            # Window specs
            node.window_specs = self.win_extractor.extract(node.sql)

            log.debug(
                "CTE %-35s  deps=%s  ops=%s",
                name, cte_deps[:3], node.operations[:4]
            )

        # 6. Final SELECT dependency detection
        for fs in plan.final_selects:
            fs.cte_refs  = self.dep_analyser.find_dependencies(fs.sql, all_cte_names, "__final__")
            fs.temp_refs = [t for t in re.findall(r"(?:FROM|JOIN)\s+(#\w+)", fs.sql, re.IGNORECASE)]

        # 7. Topological sort
        plan.topo_order = self.topo_sorter.sort(dep_graph)
        log.info("Topological order determined for %d CTEs", len(plan.topo_order))

        # 8. Multi-level aggregation detection
        plan.agg_chains = self.agg_detector.detect(plan.cte_nodes, dep_graph)
        if plan.agg_chains:
            log.warning("Found %d aggregation chain(s) — review translation carefully",
                        len(plan.agg_chains))
            for chain in plan.agg_chains:
                log.warning("  AGG CHAIN: %s → %s", chain["inner"], chain["outer"])

        return plan


# ─────────────────────────────────────────────────────────────────────────────
# STEP 11 — PySpark validator
# ─────────────────────────────────────────────────────────────────────────────

class PySparkValidator:
    """Static analysis of generated PySpark code for common SQL Server leakage."""

    SQL_SERVER_LEAKS: List[Tuple[str, str]] = [
        (r"\bISNULL\s*\(",              "ISNULL() → use coalesce()"),
        (r"\bDATEADD\s*\(",             "DATEADD() → use date_add() or expr('INTERVAL ...')"),
        (r"\bDATEDIFF\s*\(\s*DAY",      "DATEDIFF(DAY,...) → use datediff(end,start) — args reversed in PySpark"),
        (r"\bDATEPART\s*\(",            "DATEPART() → use year()/month()/quarter()/weekofyear()"),
        (r"\bGETDATE\s*\(\s*\)",        "GETDATE() → use current_timestamp()"),
        (r"\bSELECT\s+TOP\s+\d+\b",    "SELECT TOP N → use .limit(N)"),
        (r"@@\w+",                      "@@variable → SQL Server specific, not valid in PySpark"),
        (r"\bDECLARE\s+@",             "DECLARE @var → use Python variable"),
        (r"\bNOCOUNT\b",               "SET NOCOUNT → not valid in PySpark"),
        (r"\bGO\b\s*$",                "GO batch separator → not valid in Python"),
        (r"\bINTO\s+#\w+",             "SELECT INTO #temp → assign to Python variable instead"),
        (r"\bWITH\s+\w+\s+AS\s*\(",   "WITH CTE syntax inside Python → use Python DataFrame variable"),
        (r"\.sql\s*\(",                "spark.sql() calls defeat the purpose — use DataFrame API"),
        (r"\bLEN\s*\(",                "LEN() → use length() in PySpark"),
        (r"\bIIF\s*\(",                "IIF() → use when().otherwise() in PySpark"),
        (r"\bSTUFF\s*\(",              "STUFF() → use concat/substring equivalent in PySpark"),
        (r"\bCHARINDEX\s*\(",         "CHARINDEX() → use locate() in PySpark"),
    ]

    REQUIRED_IMPORTS = {
        r"\bWindow\b":                  "from pyspark.sql.window import Window",
        r"\bDecimalType\b":             "from pyspark.sql.types import DecimalType",
        r"\bArrayType\b":               "from pyspark.sql.types import ArrayType",
        r"\bStructType\b":              "from pyspark.sql.types import StructType",
        r"\bMapType\b":                 "from pyspark.sql.types import MapType",
    }

    def validate(self, code: str, label: str) -> List[str]:
        issues = []

        # Check SQL Server leakage
        for pattern, message in self.SQL_SERVER_LEAKS:
            if re.search(pattern, code, re.IGNORECASE):
                issues.append(f"[{label}] SQL Server syntax leak: {message}")

        # Check missing imports
        for usage_pattern, import_stmt in self.REQUIRED_IMPORTS.items():
            if re.search(usage_pattern, code) and import_stmt not in code:
                issues.append(f"[{label}] Missing import: {import_stmt}")

        # Check variable assignment exists
        var_name = label.split("/")[-1]   # handle "block_0/cte_name" labels
        if "=" not in code:
            issues.append(f"[{label}] No assignment found — likely incomplete code")

        # Check for datediff argument order (common mistake)
        if re.search(r"datediff\s*\(\s*['\"]day['\"]", code, re.IGNORECASE):
            issues.append(f"[{label}] datediff — possible arg order issue: PySpark is datediff(end, start), no DAY param")

        return issues


# ─────────────────────────────────────────────────────────────────────────────
# STEP 12 — Claude translator
# ─────────────────────────────────────────────────────────────────────────────

SYSTEM_PROMPT = """You are an expert PySpark engineer translating SQL Server SQL to PySpark DataFrame API code.

STRICT OUTPUT RULES:
1. Output ONLY valid Python/PySpark code — no markdown fences, no explanations before or after
2. Every output variable MUST match the exact name specified in the task
3. Never use spark.sql() — always use the DataFrame API

MAPPING RULES — SQL Server → PySpark:
• ISNULL(a, b)                → coalesce(a, b)
• GETDATE()                   → current_timestamp()
• DATEADD(DAY, n, col)        → date_add(col, n)
• DATEDIFF(DAY, start, end)   → datediff(end, start)   ← ARGS REVERSED in PySpark
• DATEPART(QUARTER, col)      → quarter(col)
• DATEPART(WEEK, col)         → weekofyear(col)
• YEAR(col) / MONTH(col)      → year(col) / month(col)
• DATENAME(WEEKDAY, col)      → date_format(col, "EEEE")
• EOMONTH(col)                → last_day(col)
• LEN(col)                    → length(col)
• CHARINDEX(a, b)             → locate(a, b)
• STUFF(str, start, len, rep) → concat(substring(str,1,start-1), rep, substring(str,start+len))
• IIF(cond, t, f)             → when(cond, t).otherwise(f)
• CAST(x AS DECIMAL(p,s))     → col.cast(DecimalType(p,s))
• TOP N                       → .limit(N) or Window row_number filter
• LEAST(a,b)                  → least(a, b)
• GREATEST(a,b)               → greatest(a, b)
• STDEV(col)                  → stddev(col)
• EXP(x)                      → exp(x)
• @@SERVERNAME                → lit(spark.conf.get("spark.app.name"))

WINDOW FUNCTIONS:
from pyspark.sql.window import Window
w = Window.partitionBy("col").orderBy("col")
• ROW_NUMBER() OVER (...)      → row_number().over(w)
• RANK() / DENSE_RANK()        → rank().over(w) / dense_rank().over(w)
• NTILE(n)                     → ntile(n).over(w)
• PERCENT_RANK()               → percent_rank().over(w)
• LAG(col, n, default)         → lag(col, n, default).over(w)
• LEAD(col, n, default)        → lead(col, n, default).over(w)
• ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  → Window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

JOINS:
• INNER JOIN  → how="inner"
• LEFT JOIN   → how="left"
• RIGHT JOIN  → how="right"
• CROSS JOIN  → .crossJoin(other)
• EXISTS subquery → rewrite as LEFT SEMI JOIN (.join(other, on=..., how="left_semi"))

CASE WHEN:
  F.when(condition1, value1)
   .when(condition2, value2)
   .otherwise(default_value)

SUBQUERIES in FROM:
  Assign to an intermediate DataFrame variable, then join or use it.

SOURCE TABLES:
  For dbo.tableName → spark.table("dbo.tableName")  or  spark.read.table("dbo.tableName")
  For #temp tables  → use the Python variable name already defined upstream

IMPORTS: Include all necessary imports at the top of every code block.
"""


class ClaudeTranslator:
    """Handles all Claude API calls with retry logic."""

    def __init__(self, model: str, max_retries: int = 3):
        if not ANTHROPIC_AVAILABLE:
            raise ImportError("anthropic package not installed. Run: pip install anthropic")
        self.client      = anthropic.Anthropic()
        self.model       = model
        self.max_retries = max_retries
        self.validator   = PySparkValidator()

    def translate_cte(
        self,
        node: CTENode,
        all_nodes: Dict[str, CTENode],
    ) -> str:
        """Translate a single CTE. Returns generated PySpark code string."""
        dep_context  = self._build_dep_context(node, all_nodes)
        case_hints   = self._build_case_hints(node)
        window_hints = self._build_window_hints(node)
        agg_warning  = "⚠️  AGG CHAIN: This CTE re-aggregates another aggregated CTE — be careful with column references.\n" if node.agg_chain else ""

        prompt = f"""Translate this single SQL Server CTE to PySpark.

CTE NAME     : {node.name}
OPERATIONS   : {', '.join(node.operations)}
DEPENDENCIES : {node.depends_on if node.depends_on else 'None (reads from dbo.* source tables)'}
TEMP DEPS    : {node.temp_deps if node.temp_deps else 'None'}
{agg_warning}
{dep_context}
{case_hints}
{window_hints}

SQL TO TRANSLATE:
{node.sql}

REQUIREMENTS:
- Output variable MUST be named exactly: {node.name}
- Use dependency DataFrames by their exact names shown in DEPENDENCY CODE above
- For dbo.table references: spark.table("dbo.table")
- Add # comments above complex expressions
- Include all imports at top of this block
- Output: single DataFrame expression assigned to {node.name}

OUTPUT (PySpark code only — no markdown, no explanation):"""

        return self._call_with_retry(prompt, max_tokens=4096)

    def translate_final_select(
        self,
        fs: FinalSelect,
        all_nodes: Dict[str, CTENode],
        topo_order: List[str],
        select_index: int,
    ) -> str:
        """Translate the final (or intermediate) SELECT."""
        available_vars = "\n".join(
            f"  {name:40s}  # ops: {', '.join(all_nodes[name].operations[:3])}"
            for name in topo_order
            if name in all_nodes
        )

        prompt = f"""Translate this SQL Server final SELECT to PySpark.
This is final SELECT #{select_index + 1} in the script.

AVAILABLE DATAFRAMES (already generated Python variables):
{available_vars}

FINAL SQL:
{fs.sql}

REQUIREMENTS:
- Result DataFrame MUST be named: final_result_{select_index}
- Use available DataFrame variables by exact name — do not re-derive them
- LEFT JOIN  → how="left"
- INNER JOIN → how="inner"
- For NULLS LAST: .orderBy(F.col("col").asc_nulls_last())
- Include all imports
- Add section comments matching the SELECT structure

OUTPUT (PySpark code only — no markdown, no explanation):"""

        return self._call_with_retry(prompt, max_tokens=8192)

    def _call_with_retry(self, prompt: str, max_tokens: int) -> str:
        last_exc = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.client.messages.create(
                    model=self.model,
                    max_tokens=max_tokens,
                    system=SYSTEM_PROMPT,
                    messages=[{"role": "user", "content": prompt}],
                )
                code = response.content[0].text
                return self._strip_fences(code)
            except Exception as e:
                if ANTHROPIC_AVAILABLE and isinstance(e, anthropic.RateLimitError):
                    wait = 2 ** attempt
                    log.warning("Rate limit hit — waiting %ds (attempt %d/%d)", wait, attempt, self.max_retries)
                    time.sleep(wait)
                    last_exc = None
                elif ANTHROPIC_AVAILABLE and isinstance(e, anthropic.APIStatusError):
                    log.error("API error (attempt %d/%d): %s", attempt, self.max_retries, e)
                    last_exc = e
                    time.sleep(2)
                else:
                    log.error("Unexpected error (attempt %d/%d): %s", attempt, self.max_retries, e)
                    last_exc = e
                    time.sleep(1)

        raise RuntimeError(f"Claude API failed after {self.max_retries} attempts") from last_exc

    def _build_dep_context(self, node: CTENode, all_nodes: Dict[str, CTENode]) -> str:
        if not node.depends_on:
            return ""
        lines = ["DEPENDENCY CODE (use these variable names directly):\n"]
        for dep in node.depends_on:
            if dep in all_nodes and all_nodes[dep].generated_code:
                code_lines = all_nodes[dep].generated_code.strip().split("\n")
                # Pass last 25 lines of each dependency to keep prompt focused
                snippet = "\n".join(code_lines[-25:])
                lines.append(f"# ── {dep} ──\n{snippet}\n")
        return "\n".join(lines)

    def _build_case_hints(self, node: CTENode) -> str:
        if not node.case_analysis:
            return ""
        hints = ["CASE WHEN TRANSLATION HINTS:"]
        for ca in node.case_analysis:
            for h in ca.get("translation_hints", []):
                hints.append(f"  • {h}")
        return "\n".join(hints) + "\n" if len(hints) > 1 else ""

    def _build_window_hints(self, node: CTENode) -> str:
        if not node.window_specs:
            return ""
        hints = ["WINDOW SPEC HINTS (pre-computed for you):"]
        for ws in node.window_specs[:5]:   # cap at 5 per CTE
            hints.append(f"  • {ws['function']}() → {ws['pyspark_hint']}")
        return "\n".join(hints) + "\n"

    @staticmethod
    def _strip_fences(text: str) -> str:
        text = text.strip()
        text = re.sub(r"^```[a-zA-Z]*\n?", "", text)
        text = re.sub(r"\n?```$",           "", text)
        return text.strip()


# ─────────────────────────────────────────────────────────────────────────────
# STEP 13 — File assembler
# ─────────────────────────────────────────────────────────────────────────────

FILE_HEADER = '''\
"""
================================================================================
GENERATED FILE — REVIEW BEFORE DEPLOYING
Source SQL  : {source}
Generated   : {ts}
CTEs        : {num_ctes}
Final SELECTs: {num_selects}
Multi-SELECT: {multi_select}
Agg chains  : {agg_chains}
================================================================================
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    DecimalType, StringType, IntegerType, LongType,
    DoubleType, FloatType, BooleanType, DateType, TimestampType,
)
from pyspark.sql.functions import (
    col, lit, when, coalesce,
    sum as _sum, avg, min as _min, max as _max,
    count, countDistinct,
    row_number, rank, dense_rank, ntile, percent_rank,
    lag, lead, first, last,
    year, month, quarter, weekofyear, dayofmonth, dayofweek,
    date_add, date_sub, datediff, date_format, last_day,
    current_date, current_timestamp, add_months,
    exp, log, sqrt, abs as _abs,
    greatest, least,
    regexp_replace, concat, concat_ws,
    substring, length, lower, upper, trim, locate,
    round as _round, ceil, floor,
    stddev, variance,
    expr, struct, array,
)
import datetime

# ── SparkSession ──────────────────────────────────────────────────────────────
spark = SparkSession.builder \\
    .appName("SQL_to_PySpark_Translation") \\
    .config("spark.sql.adaptive.enabled", "true") \\
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \\
    .getOrCreate()

# Match SQL Server NULL / integer division behaviour
spark.conf.set("spark.sql.ansi.enabled", "false")

# ── Parameters (from SQL Server DECLARE @variables) ──────────────────────────
# Replace these with your parameter injection mechanism (Databricks widgets, etc.)
REPORT_START_DATE    = "2023-01-01"
REPORT_END_DATE      = "2023-12-31"
PRIOR_YEAR_START     = "2022-01-01"
PRIOR_YEAR_END       = "2022-12-31"
CHURN_WINDOW_DAYS    = 90
HIGH_VALUE_THRESHOLD = 5000.00
LOW_STOCK_THRESHOLD  = 50
REGION_FILTER        = None   # None = all regions

report_start   = F.lit(REPORT_START_DATE).cast(DateType())
report_end     = F.lit(REPORT_END_DATE).cast(DateType())
prior_yr_start = F.lit(PRIOR_YEAR_START).cast(DateType())
prior_yr_end   = F.lit(PRIOR_YEAR_END).cast(DateType())
churn_days     = F.lit(CHURN_WINDOW_DAYS)
high_val_thr   = F.lit(HIGH_VALUE_THRESHOLD)
low_stock_thr  = F.lit(LOW_STOCK_THRESHOLD)

# ─────────────────────────────────────────────────────────────────────────────
'''

SECTION_DIVIDER = "\n# {bar}\n# CTE: {name}\n# Ops: {ops}\n# Deps: {deps}\n# {bar}\n"


class FileAssembler:

    def assemble(self, plan: TranslationPlan, source_sql_file: str) -> str:
        import datetime as dt
        agg_chain_str = "; ".join(f"{c['inner']}→{c['outer']}" for c in plan.agg_chains) or "None"

        header = FILE_HEADER.format(
            source=source_sql_file,
            ts=dt.datetime.now().isoformat(timespec="seconds"),
            num_ctes=len(plan.cte_nodes),
            num_selects=len(plan.final_selects),
            multi_select=plan.multi_select,
            agg_chains=agg_chain_str,
        )

        sections = [header]

        # Agg chain warnings as prominent comments
        if plan.agg_chains:
            sections.append("# ⚠️  AGGREGATION CHAINS — review these carefully:\n")
            for chain in plan.agg_chains:
                sections.append(f"# {chain['warning']}\n")
            sections.append("\n")

        # CTE sections in topological order
        for name in plan.topo_order:
            node = plan.cte_nodes.get(name)
            if not node:
                continue
            bar = "=" * 72
            divider = SECTION_DIVIDER.format(
                bar=bar,
                name=name,
                ops=", ".join(node.operations[:6]),
                deps=node.depends_on if node.depends_on else "source tables",
            )
            sections.append(divider)

            if node.warnings:
                for w in node.warnings:
                    sections.append(f"# ⚠️  {w}\n")

            if node.generated_code:
                sections.append(node.generated_code)
            else:
                sections.append(f"# ❌ Translation failed for: {name}")

            sections.append("\n\n")

        # Final SELECT sections
        for i, fs in enumerate(plan.final_selects):
            bar = "=" * 72
            label = "FINAL SELECT" if len(plan.final_selects) == 1 else f"INTERMEDIATE SELECT #{i+1}"
            sections.append(f"\n# {bar}\n# {label}\n# {bar}\n")
            if fs.generated_code:
                sections.append(fs.generated_code)
            else:
                sections.append(f"# ❌ Translation failed for {label}")
            sections.append("\n\n")

        # Output stub
        sections.append(
            "# ─────────────────────────────────────────────────────────────────\n"
            "# OUTPUT — write to Delta table or register as temp view\n"
            "# ─────────────────────────────────────────────────────────────────\n"
        )
        for i in range(len(plan.final_selects)):
            var = f"final_result_{i}"
            sections.append(
                f'# {var}.write.format("delta").mode("overwrite").saveAsTable("analytics.output_{i}")\n'
                f'# {var}.createOrReplaceTempView("output_{i}")\n'
            )

        return "\n".join(sections)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 14 — Validation report
# ─────────────────────────────────────────────────────────────────────────────

class ValidationReporter:

    def __init__(self):
        self.validator = PySparkValidator()

    def generate(self, plan: TranslationPlan) -> str:
        lines = [
            "=" * 72,
            "PYSPARK TRANSLATION VALIDATION REPORT",
            "=" * 72,
            "",
        ]

        total_issues = 0
        failed_ctes  = []

        for name in plan.topo_order:
            node = plan.cte_nodes.get(name)
            if not node:
                continue

            if not node.generated_code:
                lines.append(f"  ❌  {name:40s}  GENERATION FAILED")
                failed_ctes.append(name)
                total_issues += 1
                continue

            issues = self.validator.validate(node.generated_code, name)
            status = "✅" if not issues else f"⚠️  {len(issues)} issue(s)"
            lines.append(f"  {status}  {name:40s}  ops={', '.join(node.operations[:3])}")
            for iss in issues:
                lines.append(f"        → {iss}")
            total_issues += len(issues)

        for i, fs in enumerate(plan.final_selects):
            label = f"final_select_{i}"
            if not fs.generated_code:
                lines.append(f"  ❌  {label}  GENERATION FAILED")
                total_issues += 1
                continue
            issues = self.validator.validate(fs.generated_code, label)
            status = "✅" if not issues else f"⚠️  {len(issues)} issue(s)"
            lines.append(f"  {status}  {label}")
            for iss in issues:
                lines.append(f"        → {iss}")
            total_issues += len(issues)

        lines += [
            "",
            f"CTEs translated     : {len(plan.topo_order)}",
            f"CTEs failed         : {len(failed_ctes)}",
            f"Agg chains detected : {len(plan.agg_chains)}",
            f"Multi-SELECT script : {plan.multi_select}",
            f"Total issues found  : {total_issues}",
            "",
            "=" * 72,
        ]

        if failed_ctes:
            lines.append(f"FAILED CTEs: {', '.join(failed_ctes)}")
        if total_issues == 0:
            lines.append("✅ All CTEs passed static validation — validate SQL LOGIC manually.")
        else:
            lines.append("Fix flagged issues. Pay special attention to datediff() arg order and agg chains.")

        return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 15 — Main orchestrator
# ─────────────────────────────────────────────────────────────────────────────

class Orchestrator:

    def __init__(self, model: str, dry_run: bool = False):
        self.plan_builder  = PlanBuilder()
        self.translator    = ClaudeTranslator(model) if not dry_run else None
        self.assembler     = FileAssembler()
        self.reporter      = ValidationReporter()
        self.dry_run       = dry_run

    def run(self, sql_file: str, output_file: str) -> None:
        # ── Read SQL ──────────────────────────────────────────────────────────
        log.info("Reading: %s", sql_file)
        with open(sql_file, "r", encoding="utf-8") as f:
            raw_sql = f.read()
        log.info("Loaded %d lines", raw_sql.count("\n"))

        # ── Build plan ────────────────────────────────────────────────────────
        log.info("Analysing SQL structure...")
        plan = self.plan_builder.build(raw_sql)
        self._log_plan_summary(plan)

        if self.dry_run:
            log.info("[DRY RUN] Skipping Claude translation")
            for name, node in plan.cte_nodes.items():
                node.generated_code = (
                    f"# [DRY RUN] {name}\n"
                    f"# ops: {', '.join(node.operations)}\n"
                    f"# deps: {node.depends_on}\n"
                    f"{name} = spark.table('dbo.placeholder_{name}')\n"
                )
                node.translation_ok = True
            for i, fs in enumerate(plan.final_selects):
                fs.generated_code = f"# [DRY RUN] final_result_{i} = None\nfinal_result_{i} = spark.table('dbo.placeholder')\n"
        else:
            # ── Translate CTEs in topological order ───────────────────────────
            log.info("Translating %d CTEs via Claude %s...", len(plan.topo_order), self.translator.model)

            for idx, cte_name in enumerate(plan.topo_order, 1):
                node = plan.cte_nodes[cte_name]
                log.info("[%d/%d] CTE: %s  (ops: %s)",
                         idx, len(plan.topo_order), cte_name,
                         ", ".join(node.operations[:4]))
                try:
                    code = self.translator.translate_cte(node, plan.cte_nodes)
                    node.generated_code = code
                    node.translation_ok = True

                    # Immediate post-generation validation
                    issues = self.reporter.validator.validate(code, cte_name)
                    if issues:
                        node.warnings.extend(issues)
                        for iss in issues:
                            log.warning("  %s", iss)
                    log.info("  ✅ %s translated (%d lines)", cte_name, code.count("\n"))

                except Exception as e:
                    log.error("  ❌ %s FAILED: %s", cte_name, e)
                    node.generated_code = f"# ❌ TRANSLATION FAILED: {e}\n{cte_name} = None\n"
                    node.translation_ok = False

            # ── Translate final SELECTs ────────────────────────────────────────
            for i, fs in enumerate(plan.final_selects):
                log.info("Translating final SELECT #%d ...", i + 1)
                try:
                    code = self.translator.translate_final_select(
                        fs, plan.cte_nodes, plan.topo_order, i
                    )
                    fs.generated_code = code
                    log.info("  ✅ Final SELECT #%d translated", i + 1)
                except Exception as e:
                    log.error("  ❌ Final SELECT #%d FAILED: %s", i + 1, e)
                    fs.generated_code = f"# ❌ TRANSLATION FAILED: {e}\nfinal_result_{i} = None\n"

        # ── Assemble output ────────────────────────────────────────────────────
        log.info("Assembling output file...")
        output_code = self.assembler.assemble(plan, sql_file)
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(output_code)
        log.info("✅ Output written: %s", output_file)

        # ── Validation report ──────────────────────────────────────────────────
        report = self.reporter.generate(plan)
        print("\n" + report)

        report_file = re.sub(r"\.py$", "_validation.txt", output_file)
        with open(report_file, "w", encoding="utf-8") as f:
            f.write(report)
        log.info("📋 Validation report: %s", report_file)

        # ── Analysis JSON (useful for debugging) ──────────────────────────────
        analysis_file = re.sub(r"\.py$", "_analysis.json", output_file)
        self._write_analysis_json(plan, analysis_file)
        log.info("🔍 Analysis JSON: %s", analysis_file)

    def _log_plan_summary(self, plan: TranslationPlan) -> None:
        log.info("─" * 60)
        log.info("Blocks parsed      : %d", len(plan.blocks))
        log.info("CTEs extracted     : %d", len(plan.cte_nodes))
        log.info("Final SELECTs      : %d", len(plan.final_selects))
        log.info("Multi-SELECT       : %s", plan.multi_select)
        log.info("Agg chains         : %d", len(plan.agg_chains))
        log.info("─" * 60)
        log.info("Topological order:")
        for i, name in enumerate(plan.topo_order, 1):
            node = plan.cte_nodes[name]
            log.info(
                "  %2d. %-35s  deps=%-30s  ops=%s",
                i, name,
                str(node.depends_on[:3]) if node.depends_on else "[]",
                ", ".join(node.operations[:3]),
            )
        log.info("─" * 60)

    def _write_analysis_json(self, plan: TranslationPlan, path: str) -> None:
        data = {
            "ctes": {
                name: {
                    "depends_on":   node.depends_on,
                    "temp_deps":    node.temp_deps,
                    "operations":   node.operations,
                    "agg_chain":    node.agg_chain,
                    "case_count":   len(node.case_analysis),
                    "window_count": len(node.window_specs),
                    "translation_ok": node.translation_ok,
                    "warnings":     node.warnings,
                }
                for name, node in plan.cte_nodes.items()
            },
            "topo_order":   plan.topo_order,
            "agg_chains":   plan.agg_chains,
            "multi_select": plan.multi_select,
            "blocks": [
                {
                    "index":     b.index,
                    "type":      b.block_type,
                    "ctes":      b.cte_names,
                    "wrote":     b.temp_tables_written,
                    "read":      b.temp_tables_read,
                }
                for b in plan.blocks
            ],
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Production-grade SQL Server → PySpark translator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent("""
            Examples:
              # Full translation
              python sql_to_pyspark_production.py \\
                  --sql_file query.sql --output out.py

              # Dry run (test parsing without API calls)
              python sql_to_pyspark_production.py \\
                  --sql_file query.sql --output out.py --dry_run

              # Verbose debug logging
              python sql_to_pyspark_production.py \\
                  --sql_file query.sql --output out.py --verbose
        """),
    )
    p.add_argument("--sql_file", required=True,  help="Input SQL Server .sql file")
    p.add_argument("--output",   required=True,  help="Output .py PySpark file")
    p.add_argument("--model",    default="claude-sonnet-4-6", help="Anthropic model")
    p.add_argument("--dry_run",  action="store_true", help="Parse only, skip Claude API calls")
    p.add_argument("--verbose",  action="store_true", help="Enable DEBUG logging")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if not args.dry_run and not os.environ.get("ANTHROPIC_API_KEY"):
        log.error("ANTHROPIC_API_KEY not set. Export it or use --dry_run.")
        sys.exit(1)

    if not SQLGLOT_AVAILABLE:
        log.warning("sqlglot not installed — using regex-only parser. Install with: pip install sqlglot")
    if not NETWORKX_AVAILABLE:
        log.warning("networkx not installed — using built-in Kahn sort. Install with: pip install networkx")

    try:
        orchestrator = Orchestrator(model=args.model, dry_run=args.dry_run)
        orchestrator.run(sql_file=args.sql_file, output_file=args.output)
    except Exception:
        log.error("Fatal error:\n%s", traceback.format_exc())
        sys.exit(1)


if __name__ == "__main__":
    main()
