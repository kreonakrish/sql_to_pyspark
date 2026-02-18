"""
================================================================================
sql_to_pyspark_translator.py
================================================================================
Translates complex SQL Server SQL files (with nested CTEs) to PySpark code
using Claude Sonnet via the Anthropic API.

Pipeline:
  1. Parse SQL → extract CTEs + final SELECT
  2. Build CTE dependency DAG
  3. Topological sort (leaf → root)
  4. Per-CTE classification (what operations are used)
  5. Per-CTE code generation with context accumulation
  6. Final SELECT generation
  7. Assemble into a single PySpark Python file

Usage:
    pip install anthropic sqlglot networkx

    python sql_to_pyspark_translator.py \
        --sql_file ecommerce_analytics.sql \
        --output_file output_pyspark.py \
        --model claude-sonnet-4-6

Environment:
    ANTHROPIC_API_KEY must be set.
================================================================================
"""

import os
import re
import sys
import json
import argparse
import textwrap
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple, Set

import anthropic
import sqlglot
from sqlglot import exp
import networkx as nx

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("sql2pyspark")


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------
@dataclass
class CTENode:
    name: str
    sql: str
    depends_on: List[str] = field(default_factory=list)
    operations: List[str] = field(default_factory=list)
    generated_pyspark: Optional[str] = None
    generation_notes: Optional[str] = None


@dataclass
class TranslationContext:
    cte_nodes: Dict[str, CTENode] = field(default_factory=dict)
    topo_order: List[str] = field(default_factory=list)
    final_select_sql: Optional[str] = None
    final_select_pyspark: Optional[str] = None
    preamble_sql: Optional[str] = None          # DECLARE / SET statements
    generated_pyspark_outputs: Dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Step 1 — SQL parsing
# ---------------------------------------------------------------------------

def extract_declare_statements(sql: str) -> Tuple[str, str]:
    """
    Split off DECLARE / SET variable blocks from the main SQL.
    Returns (preamble, body).
    """
    lines = sql.split("\n")
    preamble_lines = []
    body_lines = []
    in_with = False

    for line in lines:
        stripped = line.strip().upper()
        if stripped.startswith("WITH ") or stripped.startswith("WITH\n") or in_with:
            in_with = True
            body_lines.append(line)
        elif stripped.startswith("DECLARE") or stripped.startswith("SET "):
            preamble_lines.append(line)
        else:
            body_lines.append(line)

    return "\n".join(preamble_lines), "\n".join(body_lines)


def parse_ctes_manually(sql: str) -> Tuple[Dict[str, str], str]:
    """
    Manually parse CTEs from a WITH ... SELECT statement.
    sqlglot handles most cases but SQL Server dialect + complex nested queries
    benefit from a supplementary manual parser.

    Returns:
        cte_map   : {cte_name: cte_sql_body}
        final_sql : the text of the final SELECT (after all CTEs)
    """
    # Normalise line endings
    sql = sql.replace("\r\n", "\n").strip()

    # Remove block comments  /* ... */
    sql_no_comments = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    # Remove inline comments  -- ...
    sql_no_comments = re.sub(r"--[^\n]*", "", sql_no_comments)

    # Find the WITH keyword that starts the CTE block
    with_match = re.search(r"\bWITH\b", sql_no_comments, re.IGNORECASE)
    if not with_match:
        return {}, sql  # no CTEs found

    body = sql_no_comments[with_match.end():].strip()

    cte_map: Dict[str, str] = {}

    # Iteratively peel off one CTE at a time
    # Each CTE looks like:   cte_name AS ( ... )
    while True:
        # Match "cte_name AS ("
        name_match = re.match(
            r"(\w+)\s+AS\s*\(",
            body,
            re.IGNORECASE,
        )
        if not name_match:
            break

        cte_name = name_match.group(1)
        start_paren = name_match.end() - 1   # position of '('

        # Walk forward counting parentheses to find the matching ')'
        depth = 0
        pos = start_paren
        while pos < len(body):
            if body[pos] == "(":
                depth += 1
            elif body[pos] == ")":
                depth -= 1
                if depth == 0:
                    break
            pos += 1

        cte_body = body[start_paren + 1: pos].strip()
        cte_map[cte_name] = cte_body

        # Advance past the closing paren + optional comma
        remainder = body[pos + 1:].strip()
        if remainder.startswith(","):
            remainder = remainder[1:].strip()

        # If what follows is SELECT / INSERT / UPDATE — we're at the final query
        if re.match(r"\b(SELECT|INSERT|UPDATE|DELETE|MERGE)\b", remainder, re.IGNORECASE):
            body = remainder
            break

        body = remainder

    final_sql = body.strip()
    return cte_map, final_sql


def find_cte_references(cte_sql: str, known_cte_names: Set[str]) -> List[str]:
    """
    Find which of the known CTE names appear as table references inside a CTE body.
    Simple regex approach — good enough for FROM/JOIN clauses.
    """
    # Look for word-boundary matches against known names
    refs = []
    for name in known_cte_names:
        pattern = rf"\b{re.escape(name)}\b"
        if re.search(pattern, cte_sql, re.IGNORECASE):
            refs.append(name)
    return refs


def classify_operations(cte_sql: str) -> List[str]:
    """
    Classify what SQL operations are present in a CTE body.
    Used to drive targeted RAG retrieval (not implemented here) and
    to label the CTE in the prompt.
    """
    sql_upper = cte_sql.upper()
    ops = []

    checks = [
        ("window_function",    r"\bOVER\s*\("),
        ("aggregation",        r"\bGROUP\s+BY\b"),
        ("join",               r"\b(INNER|LEFT|RIGHT|FULL|CROSS)\s+JOIN\b|\bJOIN\b"),
        ("subquery",           r"\(\s*SELECT\b"),
        ("case_when",          r"\bCASE\s+WHEN\b"),
        ("union",              r"\bUNION\b"),
        ("analytical_function",r"\b(LAG|LEAD|ROW_NUMBER|RANK|DENSE_RANK|NTILE|PERCENT_RANK|CUME_DIST|FIRST_VALUE|LAST_VALUE)\s*\("),
        ("running_total",      r"\bROWS\s+BETWEEN\b|\bRANGE\s+BETWEEN\b"),
        ("date_function",      r"\b(DATEADD|DATEDIFF|DATEPART|DATENAME|YEAR|MONTH|DAY|GETDATE)\s*\("),
        ("string_function",    r"\b(CHARINDEX|SUBSTRING|LEN|LTRIM|RTRIM|REPLACE|CONCAT|FORMAT)\s*\("),
        ("coalesce_isnull",    r"\b(COALESCE|ISNULL|NULLIF)\s*\("),
        ("exists_clause",      r"\bEXISTS\s*\("),
        ("distinct",           r"\bSELECT\s+DISTINCT\b"),
        ("top_clause",         r"\bSELECT\s+TOP\b"),
        ("pivot",              r"\bPIVOT\b"),
        ("cross_apply",        r"\bCROSS\s+APPLY\b|\bOUTER\s+APPLY\b"),
        ("cte_reference",      r"\bWITH\b"),
    ]

    for op_name, pattern in checks:
        if re.search(pattern, sql_upper):
            ops.append(op_name)

    return ops if ops else ["simple_select"]


# ---------------------------------------------------------------------------
# Step 2 — Build DAG and topological sort
# ---------------------------------------------------------------------------

def build_dependency_graph(cte_map: Dict[str, str]) -> Tuple[Dict[str, CTENode], List[str]]:
    """
    Build a CTENode dict and topologically sorted order.
    """
    known_names = set(cte_map.keys())
    nodes: Dict[str, CTENode] = {}

    for name, sql in cte_map.items():
        deps = [d for d in find_cte_references(sql, known_names) if d != name]
        ops  = classify_operations(sql)
        nodes[name] = CTENode(
            name=name,
            sql=sql,
            depends_on=list(dict.fromkeys(deps)),   # deduplicate, preserve order
            operations=ops,
        )

    # Build networkx DAG
    G = nx.DiGraph()
    for name, node in nodes.items():
        G.add_node(name)
        for dep in node.depends_on:
            if dep in known_names:
                G.add_edge(dep, name)   # dep must come before name

    if not nx.is_directed_acyclic_graph(G):
        cycles = list(nx.find_cycle(G))
        raise ValueError(f"Circular CTE dependency detected: {cycles}")

    topo_order = list(nx.topological_sort(G))

    log.info("CTE dependency graph built. Topological order:")
    for i, name in enumerate(topo_order, 1):
        log.info("  %2d. %-35s  ops=%s", i, name, nodes[name].operations)

    return nodes, topo_order


# ---------------------------------------------------------------------------
# Step 3 — Claude prompt helpers
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """You are an expert PySpark developer specialising in translating SQL Server SQL to PySpark DataFrame API code.

RULES — follow these exactly:
1. Output ONLY valid Python PySpark code. No markdown fences, no explanations.
2. Use the PySpark DataFrame API (spark.read, df.filter, df.join, df.groupBy, df.withColumn, df.select, Window, etc.).
3. For SQL Server date functions map as follows:
   - GETDATE()             → current_timestamp() or current_date()
   - DATEADD(day, n, col)  → col + expr(f"INTERVAL {n} DAYS") or date_add(col, n)
   - DATEDIFF(day, a, b)   → datediff(b, a)   [NOTE: PySpark arg order is reversed vs SQL Server]
   - YEAR(col)             → year(col)
   - MONTH(col)            → month(col)
   - DATEPART(QUARTER, c)  → quarter(c)
   - DATEPART(WEEK, c)     → weekofyear(c)
   - DATENAME(WEEKDAY, c)  → date_format(c, "EEEE")
4. For SQL Server string functions:
   - ISNULL(a, b)          → coalesce(a, b)
   - LEN(col)              → length(col)
   - CHARINDEX(a, b)       → locate(a, b)
5. For window functions use:
   from pyspark.sql.window import Window
   w = Window.partitionBy(...).orderBy(...)
   df.withColumn("col", rank().over(w))
6. NTILE(n)  → ntile(n).over(w)
7. PERCENT_RANK() → percent_rank().over(w)
8. LAG(col, n, default) → lag(col, n, default).over(w)
9. Running totals: use Window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
10. ROW_NUMBER() → row_number().over(w)
11. TOP N → .limit(N) or window row_number filtering
12. LEAST(a,b) → least(a, b) from pyspark.sql.functions
13. EXP(x) → exp(x)
14. STDEV → stddev(col)  from pyspark.sql.functions
15. All CAST(x AS DECIMAL(p,s)) → col.cast(DecimalType(p, s))
16. CASE WHEN → F.when(cond, val).when(...).otherwise(...)
17. Subqueries in FROM → use DataFrame as intermediate variable
18. Named parameters like @ReportStartDate → treat as Python variables already defined above
19. For CROSS JOIN (single row) → use .crossJoin(other_df)
20. Always name the result DataFrame with the CTE name, e.g.  raw_orders = ...
21. Import all needed functions at the top of each block (F.col, F.lit etc.)
22. Do NOT include SparkSession creation; assume `spark` is already available.
"""


def build_cte_prompt(
    cte_node: CTENode,
    dependency_code: Dict[str, str],
    similar_examples: str = "",
) -> str:
    """
    Build the per-CTE translation prompt.
    Only passes direct dependency code, not all previously generated code.
    """
    dep_context = ""
    if dependency_code:
        dep_context = "# ── Already generated dependency DataFrames ──\n"
        for dep_name, dep_code in dependency_code.items():
            dep_context += f"# {dep_name}:\n"
            # Include only the last 30 lines of each dep to save context
            dep_lines = dep_code.strip().split("\n")
            dep_context += "\n".join(dep_lines[-30:]) + "\n\n"

    examples_block = ""
    if similar_examples:
        examples_block = f"\n# ── Similar translation examples ──\n{similar_examples}\n"

    ops_label = ", ".join(cte_node.operations) if cte_node.operations else "simple_select"

    prompt = f"""Translate the following single SQL Server CTE to PySpark.

CTE NAME      : {cte_node.name}
OPERATIONS    : {ops_label}
DEPENDENCIES  : {cte_node.depends_on if cte_node.depends_on else 'None (reads from dbo.* tables)'}

{dep_context}
{examples_block}

SQL TO TRANSLATE:
{cte_node.sql}

REQUIREMENTS:
- Output variable must be named exactly: {cte_node.name}
- Use dependency DataFrames by their exact names listed above
- For dbo.tableName references use: spark.table("dbo.tableName")  or  spark.read.table("dbo.tableName")
- Include all necessary imports at the top of this block
- Add a brief #comment above complex expressions explaining the logic
- The output must be a single DataFrame expression assigned to {cte_node.name}

OUTPUT (Python PySpark code only, no markdown fences):"""

    return prompt


def build_final_select_prompt(
    final_sql: str,
    all_cte_names: List[str],
    generated_code_summary: str,
) -> str:
    """
    Build the final SELECT translation prompt.
    """
    return f"""Translate the following SQL Server final SELECT statement to PySpark.
This SELECT assembles the result from these already-generated DataFrames:
{', '.join(all_cte_names)}

GENERATED DATAFRAMES SUMMARY (variable names available):
{generated_code_summary}

FINAL SQL TO TRANSLATE:
{final_sql}

REQUIREMENTS:
- Start from the primary table / CTE and progressively join the others
- Use .join(other, on=..., how=...) for each join
- Map LEFT JOIN → how="left", INNER JOIN → how="inner"
- The result DataFrame must be named: final_result
- For ORDER BY use .orderBy(...)
- For NULLS LAST use .orderBy(F.col("...").asc_nulls_last())
- Include all imports
- Add comments grouping the SELECT sections (IDENTITY, REVENUE, CLV etc.)

OUTPUT (Python PySpark code only, no markdown fences):"""


# ---------------------------------------------------------------------------
# Step 4 — Generate code with Claude
# ---------------------------------------------------------------------------

def call_claude(
    client: anthropic.Anthropic,
    prompt: str,
    model: str,
    max_tokens: int = 4096,
) -> str:
    """
    Single Claude API call. Returns the text content.
    """
    response = client.messages.create(
        model=model,
        max_tokens=max_tokens,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": prompt}],
    )
    return response.content[0].text


def translate_cte(
    client: anthropic.Anthropic,
    model: str,
    cte_node: CTENode,
    all_nodes: Dict[str, CTENode],
) -> str:
    """
    Translate one CTE. Passes only direct dependency code as context.
    """
    # Only include direct dependencies' generated code
    dep_code: Dict[str, str] = {}
    for dep_name in cte_node.depends_on:
        if dep_name in all_nodes and all_nodes[dep_name].generated_pyspark:
            dep_code[dep_name] = all_nodes[dep_name].generated_pyspark

    prompt = build_cte_prompt(
        cte_node=cte_node,
        dependency_code=dep_code,
    )

    log.info("  Calling Claude for CTE: %s  (ops: %s)", cte_node.name, cte_node.operations)
    result = call_claude(client, prompt, model, max_tokens=4096)

    # Strip any accidental markdown fences
    result = strip_markdown_fences(result)
    return result


def translate_final_select(
    client: anthropic.Anthropic,
    model: str,
    final_sql: str,
    all_nodes: Dict[str, CTENode],
    topo_order: List[str],
) -> str:
    """
    Translate the final SELECT statement.
    Passes a summary of all CTE variable names (not full code) to keep context short.
    """
    summary_lines = []
    for name in topo_order:
        node = all_nodes[name]
        summary_lines.append(f"  {name:40s}  # ops: {', '.join(node.operations)}")
    summary = "\n".join(summary_lines)

    prompt = build_final_select_prompt(
        final_sql=final_sql,
        all_cte_names=topo_order,
        generated_code_summary=summary,
    )

    log.info("  Calling Claude for final SELECT...")
    result = call_claude(client, prompt, model, max_tokens=8192)
    return strip_markdown_fences(result)


def strip_markdown_fences(text: str) -> str:
    """Remove ```python ... ``` or ``` ... ``` fences if present."""
    text = re.sub(r"^```[a-zA-Z]*\n", "", text.strip())
    text = re.sub(r"\n```$", "", text.strip())
    return text.strip()


# ---------------------------------------------------------------------------
# Step 5 — Validate generated code
# ---------------------------------------------------------------------------

# Known valid PySpark function / method names
VALID_PYSPARK_METHODS = {
    # DataFrame methods
    "select", "filter", "where", "join", "groupBy", "agg", "withColumn",
    "withColumnRenamed", "drop", "dropDuplicates", "orderBy", "sort",
    "limit", "distinct", "union", "unionAll", "unionByName", "intersect",
    "subtract", "crossJoin", "alias", "toDF", "cache", "persist", "unpersist",
    "show", "collect", "toPandas", "count", "createOrReplaceTempView",
    "createTempView", "printSchema", "dtypes", "columns", "schema",
    # SQL functions (pyspark.sql.functions)
    "col", "lit", "when", "otherwise", "coalesce", "isnull", "isnan",
    "sum", "avg", "mean", "min", "max", "count", "countDistinct",
    "first", "last", "collect_list", "collect_set", "struct",
    "array", "map", "explode", "posexplode",
    "concat", "concat_ws", "substring", "length", "lower", "upper",
    "trim", "ltrim", "rtrim", "lpad", "rpad", "split", "regexp_replace",
    "regexp_extract", "locate", "instr", "format_string",
    "year", "month", "dayofmonth", "dayofweek", "dayofyear",
    "hour", "minute", "second", "quarter", "weekofyear",
    "datediff", "date_add", "date_sub", "date_format", "to_date",
    "to_timestamp", "from_unixtime", "unix_timestamp",
    "current_date", "current_timestamp", "months_between", "add_months",
    "next_day", "last_day", "trunc",
    "abs", "ceil", "floor", "round", "bround", "log", "log2", "log10",
    "exp", "pow", "sqrt", "cbrt", "signum",
    "greatest", "least", "rand", "randn",
    "cast", "expr", "sql",
    # Window functions
    "row_number", "rank", "dense_rank", "ntile",
    "lag", "lead", "percent_rank", "cume_dist",
    "first_value", "last_value", "nth_value",
    "sum", "avg", "min", "max", "count",
    # Window class
    "partitionBy", "orderBy", "rowsBetween", "rangeBetween",
    "unboundedPreceding", "unboundedFollowing", "currentRow",
    # Types
    "DecimalType", "StringType", "IntegerType", "LongType", "DoubleType",
    "FloatType", "BooleanType", "DateType", "TimestampType", "ArrayType",
    # Spark session
    "table", "read", "sql", "createDataFrame",
    # stddev
    "stddev", "stddev_pop", "stddev_samp", "variance",
}


def validate_pyspark_code(code: str, cte_name: str) -> List[str]:
    """
    Light static validation of generated PySpark code.
    Returns list of warnings/issues found.
    """
    issues = []

    # Check for SQL Server specific syntax that leaked through
    sql_server_patterns = [
        (r"\bISNULL\s*\(", "ISNULL() is SQL Server — use coalesce() in PySpark"),
        (r"\bDATEADD\s*\(", "DATEADD() is SQL Server — use date_add() in PySpark"),
        (r"\bDATEDIFF\s*\(\s*DAY", "DATEDIFF(DAY,...) is SQL Server — use datediff() in PySpark (args reversed)"),
        (r"\bDATEPART\s*\(", "DATEPART() is SQL Server — use year()/month()/quarter() etc in PySpark"),
        (r"\bGETDATE\s*\(\s*\)", "GETDATE() is SQL Server — use current_timestamp() in PySpark"),
        (r"\bTOP\s+\d+\b", "TOP N is SQL Server — use .limit(N) in PySpark"),
        (r"\bNOCOUNT\b", "SET NOCOUNT is SQL Server specific"),
        (r"@@\w+", "@@variable is SQL Server specific"),
        (r"\bDECLARE\b", "DECLARE is SQL Server specific — use Python variables"),
        (r"#\w+",    "Temp tables (#table) are SQL Server specific"),
        (r"\bWITH\s+\(",  "WITH CTE syntax inside PySpark code — translate to a variable"),
    ]

    for pattern, message in sql_server_patterns:
        if re.search(pattern, code, re.IGNORECASE):
            issues.append(f"[{cte_name}] Possible SQL Server syntax: {message}")

    # Check that the CTE name is assigned
    if f"{cte_name} =" not in code and f"{cte_name}=" not in code:
        issues.append(f"[{cte_name}] Output variable '{cte_name}' not assigned in generated code")

    # Check imports exist for Window functions if window ops detected
    if re.search(r"\bWindow\b", code) and "from pyspark.sql.window import Window" not in code:
        issues.append(f"[{cte_name}] Window used but 'from pyspark.sql.window import Window' not imported")

    return issues


# ---------------------------------------------------------------------------
# Step 6 — Assemble final file
# ---------------------------------------------------------------------------

PYSPARK_FILE_HEADER = '''"""
================================================================================
GENERATED FILE — DO NOT EDIT MANUALLY
Translated from: {source_sql_file}
Generated at  : {generated_at}
Generator     : sql_to_pyspark_translator.py
Total CTEs    : {num_ctes}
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
    col, lit, when, coalesce, isnull,
    sum as spark_sum, avg, min as spark_min, max as spark_max,
    count, countDistinct,
    row_number, rank, dense_rank, ntile, percent_rank,
    lag, lead,
    year, month, quarter, weekofyear, dayofmonth,
    date_add, date_sub, datediff, date_format,
    current_date, current_timestamp,
    exp, log, sqrt, abs as spark_abs,
    greatest, least, coalesce,
    regexp_replace, concat, concat_ws, substring, length, lower, upper,
    trim, round as spark_round, ceil, floor,
    stddev, variance,
    expr,
)
import datetime

# ============================================================
# SparkSession (assumes pre-existing session in your environment)
# ============================================================
spark = SparkSession.builder \\
    .appName("RetailCorp_Customer360") \\
    .config("spark.sql.adaptive.enabled", "true") \\
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \\
    .getOrCreate()

spark.conf.set("spark.sql.ansi.enabled", "false")   # mirrors SQL Server NULL behaviour

# ============================================================
# Parameters  (equivalent to SQL Server DECLARE @variables)
# ============================================================
REPORT_START_DATE    = "2023-01-01"
REPORT_END_DATE      = "2023-12-31"
PRIOR_YEAR_START     = "2022-01-01"
PRIOR_YEAR_END       = "2022-12-31"
CHURN_WINDOW_DAYS    = 90
HIGH_VALUE_THRESHOLD = 5000.00
LOW_STOCK_THRESHOLD  = 50
REGION_FILTER        = None     # None = all regions

report_start   = F.lit(REPORT_START_DATE).cast(DateType())
report_end     = F.lit(REPORT_END_DATE).cast(DateType())
prior_yr_start = F.lit(PRIOR_YEAR_START).cast(DateType())
prior_yr_end   = F.lit(PRIOR_YEAR_END).cast(DateType())

# ============================================================
# Generated CTE translations  ({num_ctes} CTEs)
# ============================================================
'''


def assemble_output_file(
    ctx: TranslationContext,
    source_sql_file: str,
) -> str:
    """
    Assemble all generated CTE code + final SELECT into a single Python file.
    """
    import datetime as dt
    header = PYSPARK_FILE_HEADER.format(
        source_sql_file=source_sql_file,
        generated_at=dt.datetime.now().isoformat(timespec="seconds"),
        num_ctes=len(ctx.topo_order),
    )

    sections = [header]

    for cte_name in ctx.topo_order:
        node = ctx.cte_nodes[cte_name]
        section_header = (
            f"\n# {'='*72}\n"
            f"# CTE: {cte_name}\n"
            f"# Operations: {', '.join(node.operations)}\n"
            f"# Depends on: {node.depends_on if node.depends_on else 'source tables'}\n"
            f"# {'='*72}\n"
        )
        sections.append(section_header)
        sections.append(node.generated_pyspark or f"# ⚠️  Translation failed for: {cte_name}\n")
        sections.append("\n")

    sections.append(
        f"\n# {'='*72}\n"
        f"# FINAL SELECT — Customer 360 Assembly\n"
        f"# {'='*72}\n"
    )
    sections.append(ctx.final_select_pyspark or "# ⚠️  Final SELECT translation failed\n")

    # Write result
    sections.append(
        "\n\n# ============================================================\n"
        "# Output — write to Delta / Parquet / temp view\n"
        "# ============================================================\n"
        'final_result.write.format("delta").mode("overwrite").saveAsTable("analytics.customer_360")\n'
        '# OR: final_result.createOrReplaceTempView("customer_360")\n'
    )

    return "\n".join(sections)


# ---------------------------------------------------------------------------
# Step 7 — Validation report
# ---------------------------------------------------------------------------

def generate_validation_report(
    ctx: TranslationContext,
) -> str:
    """
    Run validation on all generated CTEs and produce a text report.
    """
    report_lines = [
        "=" * 72,
        "VALIDATION REPORT",
        "=" * 72,
        "",
    ]

    total_issues = 0

    for cte_name in ctx.topo_order:
        node = ctx.cte_nodes[cte_name]
        if node.generated_pyspark:
            issues = validate_pyspark_code(node.generated_pyspark, cte_name)
            status = "✅ OK" if not issues else f"⚠️  {len(issues)} issue(s)"
            report_lines.append(f"  {cte_name:40s}  {status}")
            for issue in issues:
                report_lines.append(f"      → {issue}")
            total_issues += len(issues)
        else:
            report_lines.append(f"  {cte_name:40s}  ❌ GENERATION FAILED")
            total_issues += 1

    report_lines += [
        "",
        f"Total CTEs translated : {len(ctx.topo_order)}",
        f"Total issues found    : {total_issues}",
        "=" * 72,
    ]

    if total_issues == 0:
        report_lines.append("All CTEs passed validation — review SQL logic manually before deploying.")
    else:
        report_lines.append("Fix flagged issues before running. Review complex CTEs manually.")

    return "\n".join(report_lines)


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def translate_sql_file(
    sql_file: str,
    output_file: str,
    model: str,
    dry_run: bool = False,
) -> None:
    """
    Main entry point. Reads SQL file, translates all CTEs, writes output.
    """
    log.info("Reading SQL file: %s", sql_file)
    with open(sql_file, "r", encoding="utf-8") as f:
        raw_sql = f.read()

    log.info("SQL file loaded: %d lines", raw_sql.count("\n"))

    # --- Parse ---
    preamble, body = extract_declare_statements(raw_sql)
    log.info("Extracted preamble (%d lines), body (%d lines)",
             preamble.count("\n"), body.count("\n"))

    cte_map, final_sql = parse_ctes_manually(body)
    log.info("Parsed %d CTEs", len(cte_map))

    if not cte_map:
        log.error("No CTEs found. Check SQL file format.")
        sys.exit(1)

    # --- Build DAG ---
    nodes, topo_order = build_dependency_graph(cte_map)

    ctx = TranslationContext(
        cte_nodes=nodes,
        topo_order=topo_order,
        final_select_sql=final_sql,
        preamble_sql=preamble,
    )

    if dry_run:
        log.info("[DRY RUN] Skipping Claude API calls.")
        for name in topo_order:
            nodes[name].generated_pyspark = f"# [DRY RUN] {name} = spark.table('dbo.placeholder')"
        ctx.final_select_pyspark = "# [DRY RUN] final_result = spark.table('placeholder')"
    else:
        # --- Translate via Claude ---
        client = anthropic.Anthropic()   # reads ANTHROPIC_API_KEY from env

        log.info("\nTranslating %d CTEs with model %s...", len(topo_order), model)
        for idx, cte_name in enumerate(topo_order, 1):
            log.info("[%d/%d] Translating CTE: %s", idx, len(topo_order), cte_name)
            node = nodes[cte_name]
            try:
                generated = translate_cte(
                    client=client,
                    model=model,
                    cte_node=node,
                    all_nodes=nodes,
                )
                node.generated_pyspark = generated
                log.info("  ✅ CTE %s translated (%d lines)", cte_name, generated.count("\n"))
            except Exception as e:
                log.error("  ❌ CTE %s failed: %s", cte_name, str(e))
                node.generated_pyspark = f"# ERROR: Translation failed for {cte_name}: {e}"

        log.info("\nTranslating final SELECT...")
        try:
            ctx.final_select_pyspark = translate_final_select(
                client=client,
                model=model,
                final_sql=final_sql,
                all_nodes=nodes,
                topo_order=topo_order,
            )
            log.info("  ✅ Final SELECT translated")
        except Exception as e:
            log.error("  ❌ Final SELECT failed: %s", str(e))
            ctx.final_select_pyspark = f"# ERROR: Final SELECT translation failed: {e}"

    # --- Assemble ---
    log.info("\nAssembling output file...")
    output_code = assemble_output_file(ctx, sql_file)

    with open(output_file, "w", encoding="utf-8") as f:
        f.write(output_code)
    log.info("✅ Output written to: %s", output_file)

    # --- Validate ---
    report = generate_validation_report(ctx)
    print("\n" + report)

    report_file = output_file.replace(".py", "_validation_report.txt")
    with open(report_file, "w", encoding="utf-8") as f:
        f.write(report)
    log.info("📋 Validation report written to: %s", report_file)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Translate SQL Server CTE-heavy SQL to PySpark using Claude Sonnet",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent("""
            Examples:
              python sql_to_pyspark_translator.py \\
                  --sql_file ecommerce_analytics.sql \\
                  --output_file output_pyspark.py

              # dry run (no API calls — useful to test parsing)
              python sql_to_pyspark_translator.py \\
                  --sql_file ecommerce_analytics.sql \\
                  --output_file output_pyspark.py \\
                  --dry_run

              # use a specific model
              python sql_to_pyspark_translator.py \\
                  --sql_file ecommerce_analytics.sql \\
                  --output_file output_pyspark.py \\
                  --model claude-sonnet-4-6
        """),
    )
    parser.add_argument("--sql_file",    required=True,  help="Path to the SQL Server .sql file")
    parser.add_argument("--output_file", required=True,  help="Path to write the generated .py file")
    parser.add_argument("--model",       default="claude-sonnet-4-6",
                        help="Anthropic model to use (default: claude-sonnet-4-6)")
    parser.add_argument("--dry_run",     action="store_true",
                        help="Parse and build graph without calling the API")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    if not args.dry_run and not os.environ.get("ANTHROPIC_API_KEY"):
        log.error("ANTHROPIC_API_KEY environment variable not set.")
        sys.exit(1)

    translate_sql_file(
        sql_file=args.sql_file,
        output_file=args.output_file,
        model=args.model,
        dry_run=args.dry_run,
    )
