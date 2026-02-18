# SQL to PySpark Translator

A Python tool that translates complex SQL Server SQL files (including deeply nested CTEs) into PySpark DataFrame API code using [Claude](https://www.anthropic.com/) (Anthropic AI) via the Anthropic API.

## Overview

The translator follows a structured pipeline:

1. **Parse SQL** — extract CTEs and the final `SELECT` statement
2. **Build CTE dependency DAG** — identify which CTEs depend on others
3. **Topological sort** — order CTEs from leaf (independent) to root (dependent)
4. **Per-CTE classification** — detect which SQL operations each CTE uses (joins, window functions, aggregations, etc.)
5. **Per-CTE code generation** — call Claude Sonnet to translate each CTE to PySpark, passing only relevant dependency context
6. **Final SELECT generation** — translate the final SELECT statement that assembles all CTEs
7. **Assemble output** — combine all generated code into a single `.py` file
8. **Validation** — run static checks on the generated PySpark code and produce a validation report

## Features

- Handles complex SQL Server syntax: CTEs, window functions, `DATEADD`/`DATEDIFF`, `ISNULL`, `TOP N`, `CROSS APPLY`, `PIVOT`, etc.
- Builds a dependency graph and translates CTEs in the correct topological order
- Passes only direct dependency code as context to each Claude call (keeps prompts concise and accurate)
- Automatically maps SQL Server functions to their PySpark equivalents
- Validates generated code for common SQL Server–specific patterns that may have leaked through
- Supports a **dry-run mode** to test SQL parsing and graph building without making any API calls
- Generates a validation report alongside the translated output file

## Repository Contents

| File | Description |
|---|---|
| `sql_to_pyspark_translator.py` | Main translator script |
| `ecommerce_analytics.sql` | Example SQL Server input file (17-CTE Customer 360 analytics query) |

## Requirements

- Python 3.8+
- An Anthropic API key (set as the `ANTHROPIC_API_KEY` environment variable)

### Dependencies

Install dependencies with pip:

```bash
pip install anthropic sqlglot networkx
```

| Package | Purpose |
|---|---|
| `anthropic` | Anthropic Python SDK for calling Claude |
| `sqlglot` | SQL parsing and dialect support |
| `networkx` | CTE dependency graph construction and topological sort |

## Usage

### Basic translation

```bash
export ANTHROPIC_API_KEY="your-api-key-here"

python sql_to_pyspark_translator.py \
    --sql_file ecommerce_analytics.sql \
    --output_file output_pyspark.py
```

### Dry run (no API calls — useful to test SQL parsing)

```bash
python sql_to_pyspark_translator.py \
    --sql_file ecommerce_analytics.sql \
    --output_file output_pyspark.py \
    --dry_run
```

### Specify a model

```bash
python sql_to_pyspark_translator.py \
    --sql_file ecommerce_analytics.sql \
    --output_file output_pyspark.py \
    --model claude-sonnet-4-6
```

### CLI arguments

| Argument | Required | Default | Description |
|---|---|---|---|
| `--sql_file` | Yes | — | Path to the SQL Server `.sql` file |
| `--output_file` | Yes | — | Path for the generated `.py` file |
| `--model` | No | `claude-sonnet-4-6` | Anthropic model to use |
| `--dry_run` | No | `False` | Parse and build graph without calling the API |

## Output

The translator produces two files:

- **`<output_file>.py`** — the generated PySpark Python script, with one section per CTE and a final assembly section
- **`<output_file>_validation_report.txt`** — a static validation report listing any SQL Server–specific patterns detected in the generated code

### Example generated file structure

```python
# ========================================================================
# CTE: raw_orders
# Operations: join, date_function, case_when
# Depends on: source tables
# ========================================================================
raw_orders = spark.table("dbo.orders") \
    .filter(...)
    ...

# ========================================================================
# FINAL SELECT — Customer 360 Assembly
# ========================================================================
final_result = raw_orders.join(customer_lifetime_value, ...)
    ...

final_result.write.format("delta").mode("overwrite").saveAsTable("analytics.customer_360")
```

## Example SQL File

The included `ecommerce_analytics.sql` is a comprehensive SQL Server analytics query for **RetailCorp Customer 360**, containing 17 CTEs:

| # | CTE Name | Description |
|---|---|---|
| 01 | `raw_orders` | Base order data with date/status filters |
| 02 | `raw_customers` | Customer master with derived attributes |
| 03 | `raw_products` | Product catalogue with category hierarchy |
| 04 | `raw_inventory` | Latest inventory snapshot per SKU |
| 05 | `raw_promotions` | Promotion / coupon master |
| 06 | `raw_returns` | Return transactions linked to orders |
| 07 | `customer_order_history` | Per-customer order aggregates |
| 08 | `customer_lifetime_value` | CLV scoring with recency weighting |
| 09 | `product_sales_metrics` | Per-product revenue and volume metrics |
| 10 | `category_performance` | Category-level rollup with rankings |
| 11 | `customer_rfm_scores` | Recency / Frequency / Monetary raw scores |
| 12 | `customer_segments` | Segment labels derived from RFM quintiles |
| 13 | `regional_sales_summary` | Regional revenue with period-over-period delta |
| 14 | `daily_revenue_trends` | Daily revenue with 7-day and 30-day moving averages |
| 15 | `churn_risk_indicators` | Behavioural churn scoring per customer |
| 16 | `promotion_effectiveness` | Promo ROI and incremental revenue |
| 17 | `inventory_health` | Stock health score and reorder alerts |

## SQL Server to PySpark Function Mapping

The translator applies the following automatic mappings:

| SQL Server | PySpark |
|---|---|
| `GETDATE()` | `current_timestamp()` |
| `DATEADD(day, n, col)` | `date_add(col, n)` |
| `DATEDIFF(day, a, b)` | `datediff(b, a)` *(args reversed)* |
| `YEAR(col)` | `year(col)` |
| `MONTH(col)` | `month(col)` |
| `DATEPART(QUARTER, c)` | `quarter(c)` |
| `DATEPART(WEEK, c)` | `weekofyear(c)` |
| `DATENAME(WEEKDAY, c)` | `date_format(c, "EEEE")` |
| `ISNULL(a, b)` | `coalesce(a, b)` |
| `LEN(col)` | `length(col)` |
| `CHARINDEX(a, b)` | `locate(a, b)` |
| `TOP N` | `.limit(N)` |
| `STDEV(col)` | `stddev(col)` |
| `CAST(x AS DECIMAL(p,s))` | `col.cast(DecimalType(p, s))` |
| `CASE WHEN` | `F.when(...).when(...).otherwise(...)` |
| `@variable` | Python variable |

## Environment Variable

| Variable | Description |
|---|---|
| `ANTHROPIC_API_KEY` | Your Anthropic API key. Required unless `--dry_run` is used. |
