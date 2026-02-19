"""
================================================================================
java_sdk_crawler.py
================================================================================
Crawls a Java SDK source tree and extracts everything needed to give an LLM
the same understanding that IntelliJ's language server gives Copilot.

Extracts:
  - Class hierarchy (extends / implements chains)
  - All public method signatures (name, params, return type, generics)
  - Constructor signatures
  - Field declarations (public / protected)
  - Annotations (@Override, @Builder, custom SDK annotations)
  - Javadoc comments (class-level and method-level)
  - Enum values
  - Builder patterns (detects fluent chains)
  - Usage patterns mined from test classes
  - Method chaining sequences (how methods are called together)
  - SQL-to-SDK mappings (if tests use SQL-like naming in comments)
  - Exception declarations (throws clauses)
  - Generic type bounds

Outputs:
  1. sdk_knowledge_base.json   — full structured data
  2. sdk_api_surface.txt       — human + LLM readable compact reference
  3. sdk_chunks/               — individual JSON chunks ready for vector DB
  4. sdk_usage_examples.txt    — real usage patterns from test classes

Usage:
    python java_sdk_crawler.py \
        --sdk_root   /path/to/sdk/src/main/java \
        --test_root  /path/to/sdk/src/test/java \
        --output_dir ./sdk_knowledge \
        [--package_filter com.yourcompany.sdk] \
        [--verbose]

================================================================================
"""

from __future__ import annotations

import os
import re
import json
import logging
import argparse
import hashlib
import textwrap
from pathlib import Path
from dataclasses import dataclass, field, asdict
from collections import defaultdict
from typing import Dict, List, Optional, Set, Tuple, Any

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  │  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("sdk_crawler")


# ─────────────────────────────────────────────────────────────────────────────
# Data structures
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class JavaParam:
    name:        str
    type:        str
    is_varargs:  bool = False
    is_final:    bool = False
    annotation:  Optional[str] = None


@dataclass
class JavaMethod:
    name:            str
    return_type:     str
    params:          List[JavaParam]       = field(default_factory=list)
    javadoc:         Optional[str]         = None
    annotations:     List[str]             = field(default_factory=list)
    throws:          List[str]             = field(default_factory=list)
    modifiers:       List[str]             = field(default_factory=list)
    is_static:       bool                  = False
    is_default:      bool                  = False      # interface default method
    generics:        Optional[str]         = None
    is_builder_step: bool                  = False      # returns same type → fluent
    line_number:     int                   = 0
    raw_signature:   str                   = ""


@dataclass
class JavaField:
    name:        str
    type:        str
    modifiers:   List[str]    = field(default_factory=list)
    javadoc:     Optional[str] = None
    annotations: List[str]    = field(default_factory=list)
    default_val: Optional[str] = None


@dataclass
class JavaClass:
    name:             str
    qualified_name:   str
    package:          str
    file_path:        str
    kind:             str                  # class | interface | enum | abstract | annotation
    modifiers:        List[str]            = field(default_factory=list)
    extends:          Optional[str]        = None
    implements:       List[str]            = field(default_factory=list)
    generics:         Optional[str]        = None
    javadoc:          Optional[str]        = None
    annotations:      List[str]            = field(default_factory=list)
    methods:          List[JavaMethod]     = field(default_factory=list)
    fields:           List[JavaField]      = field(default_factory=list)
    constructors:     List[JavaMethod]     = field(default_factory=list)
    enum_values:      List[str]            = field(default_factory=list)
    inner_classes:    List[str]            = field(default_factory=list)
    is_test_class:    bool                 = False
    line_count:       int                  = 0


@dataclass
class UsagePattern:
    """A real usage sequence extracted from test code."""
    source_file:   str
    test_method:   str
    description:   str                    # from comment or method name
    code_snippet:  str
    classes_used:  List[str]              = field(default_factory=list)
    methods_used:  List[str]              = field(default_factory=list)
    chain_sequence: List[str]             = field(default_factory=list)  # method call order
    sql_equivalent: Optional[str]         = None   # if test comment mentions SQL
    tags:          List[str]              = field(default_factory=list)


@dataclass
class MethodChain:
    """Detected fluent method chain sequence."""
    start_class: str
    steps:       List[str]   # ["read()", "filter()", "joinWith()", "groupBy()", "agg()"]
    source_file: str
    context:     str          # surrounding code for context


@dataclass
class SDKKnowledgeBase:
    classes:           Dict[str, JavaClass]     = field(default_factory=dict)
    usage_patterns:    List[UsagePattern]        = field(default_factory=list)
    method_chains:     List[MethodChain]         = field(default_factory=list)
    class_hierarchy:   Dict[str, List[str]]      = field(default_factory=dict)  # parent → children
    package_map:       Dict[str, List[str]]      = field(default_factory=dict)  # pkg → class names
    sql_mappings:      List[Dict]                = field(default_factory=list)
    builder_classes:   List[str]                 = field(default_factory=list)
    entry_points:      List[str]                 = field(default_factory=list)  # likely SDK entry classes
    stats:             Dict[str, int]            = field(default_factory=dict)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — Java source parser
# ─────────────────────────────────────────────────────────────────────────────

class JavaSourceParser:
    """
    Regex + heuristic parser for Java source files.
    Does not require a JVM or javac — pure Python.

    Handles:
      - Classes, interfaces, enums, abstract classes, annotations
      - Generics (including nested generics like Map<String, List<T>>)
      - Multi-line Javadoc
      - Annotations with arguments
      - Varargs, final params
      - Fluent/builder pattern detection
      - Inner classes (names only)
    """

    # ── Compiled patterns ─────────────────────────────────────────────────────

    PACKAGE_PAT = re.compile(r"^\s*package\s+([\w.]+)\s*;", re.MULTILINE)
    IMPORT_PAT  = re.compile(r"^\s*import\s+([\w.*]+)\s*;", re.MULTILINE)

    CLASS_PAT = re.compile(
        r"(?P<javadoc>/\*\*.*?\*/\s*)?"
        r"(?P<annotations>(?:@\w+(?:\([^)]*\))?\s*)*)"
        r"(?P<modifiers>(?:public|protected|private|static|final|abstract|sealed|"
        r"non-sealed|strictfp)\s+)*"
        r"(?P<kind>class|interface|enum|@interface)\s+"
        r"(?P<name>\w+)"
        r"(?P<generics><[^{;]+?>)?"
        r"(?:\s+extends\s+(?P<extends>[\w<>, .]+?))?"
        r"(?:\s+implements\s+(?P<implements>[\w<>, .]+?))?"
        r"\s*\{",
        re.DOTALL,
    )

    METHOD_PAT = re.compile(
        r"(?P<javadoc>/\*\*.*?\*/\s*)?"
        r"(?P<annotations>(?:@\w+(?:\([^)]*\))?\s*)*)"
        r"(?P<modifiers>(?:public|protected|private|static|final|abstract|"
        r"synchronized|native|default|strictfp)\s+)*"
        r"(?P<generics><[^(]+?>)?\s*"
        r"(?P<return_type>[\w<>\[\].,? ]+?)\s+"
        r"(?P<name>\w+)\s*"
        r"\((?P<params>[^)]*)\)\s*"
        r"(?:throws\s+(?P<throws>[\w, .]+))?\s*"
        r"(?:\{|;)",
        re.DOTALL,
    )

    FIELD_PAT = re.compile(
        r"(?P<javadoc>/\*\*.*?\*/\s*)?"
        r"(?P<annotations>(?:@\w+(?:\([^)]*\))?\s*)*)"
        r"(?P<modifiers>(?:public|protected|private|static|final|volatile|transient)\s+)+"
        r"(?P<type>[\w<>\[\].,? ]+?)\s+"
        r"(?P<name>\w+)"
        r"(?:\s*=\s*(?P<default>[^;]+))?\s*;",
    )

    ENUM_VALUE_PAT = re.compile(r"^\s*([A-Z_][A-Z0-9_]*)(?:\(.*?\))?\s*[,;]", re.MULTILINE)
    JAVADOC_PAT    = re.compile(r"/\*\*(.*?)\*/", re.DOTALL)
    ANNOTATION_PAT = re.compile(r"@(\w+)(?:\([^)]*\))?")
    CHAIN_PAT      = re.compile(r"\.(\w+)\s*\(")

    # SQL keyword hints in test method names / comments
    SQL_HINT_PAT = re.compile(
        r"(?:sql|query|select|join|group\s*by|where|having|union|window|partition)",
        re.IGNORECASE,
    )

    def parse_file(self, file_path: Path, is_test: bool = False) -> Optional[JavaClass]:
        try:
            source = file_path.read_text(encoding="utf-8", errors="replace")
        except Exception as e:
            log.warning("Could not read %s: %s", file_path, e)
            return None

        source_clean = self._strip_string_literals(source)
        source_clean = self._strip_single_line_comments(source_clean)

        package = self._extract_package(source_clean)
        if package is None:
            package = ""

        # Find primary class declaration
        class_match = self._find_primary_class(source_clean, file_path.stem)
        if not class_match:
            return None

        name        = class_match.group("name")
        kind_raw    = class_match.group("kind")
        extends_raw = class_match.group("extends")
        impl_raw    = class_match.group("implements")
        generics    = class_match.group("generics")
        modifiers   = self._parse_modifiers(class_match.group("modifiers") or "")
        annotations = self._parse_annotations(class_match.group("annotations") or "")
        javadoc     = self._clean_javadoc(class_match.group("javadoc") or "")

        # Determine kind
        if "@interface" in kind_raw:
            kind = "annotation"
        elif "abstract" in modifiers:
            kind = "abstract"
        else:
            kind = kind_raw   # class | interface | enum

        qualified = f"{package}.{name}" if package else name

        java_class = JavaClass(
            name=name,
            qualified_name=qualified,
            package=package,
            file_path=str(file_path),
            kind=kind,
            modifiers=modifiers,
            extends=extends_raw.strip() if extends_raw else None,
            implements=[i.strip() for i in impl_raw.split(",")] if impl_raw else [],
            generics=generics.strip() if generics else None,
            javadoc=javadoc,
            annotations=annotations,
            is_test_class=is_test,
            line_count=source.count("\n"),
        )

        # Extract class body (between first { and matching })
        body_start = source_clean.find("{", class_match.start())
        body       = self._extract_body(source_clean, body_start)

        if kind == "enum":
            java_class.enum_values = self._extract_enum_values(body)

        java_class.fields       = self._extract_fields(body, name)
        java_class.methods      = self._extract_methods(body, name)
        java_class.constructors = self._extract_constructors(body, name)
        java_class.inner_classes = self._extract_inner_class_names(body)

        # Mark builder/fluent methods
        for m in java_class.methods:
            if m.return_type.strip() in (name, qualified, "Builder", f"{name}.Builder"):
                m.is_builder_step = True

        return java_class

    # ── Extraction helpers ────────────────────────────────────────────────────

    def _extract_package(self, source: str) -> Optional[str]:
        m = self.PACKAGE_PAT.search(source)
        return m.group(1) if m else None

    def _find_primary_class(self, source: str, stem: str) -> Optional[re.Match]:
        """Find the class declaration matching the filename (primary class)."""
        best = None
        for m in self.CLASS_PAT.finditer(source):
            if m.group("name") == stem:
                return m
            if best is None:
                best = m
        return best

    def _extract_body(self, source: str, open_brace: int) -> str:
        """Extract content between matching braces."""
        depth, pos = 0, open_brace
        while pos < len(source):
            if source[pos] == "{":
                depth += 1
            elif source[pos] == "}":
                depth -= 1
                if depth == 0:
                    return source[open_brace + 1: pos]
            pos += 1
        return source[open_brace + 1:]

    def _extract_fields(self, body: str, class_name: str) -> List[JavaField]:
        fields = []
        for m in self.FIELD_PAT.finditer(body):
            modifiers = self._parse_modifiers(m.group("modifiers") or "")
            # Skip private fields — not relevant to API surface
            if "private" in modifiers and "public" not in modifiers:
                continue
            fields.append(JavaField(
                name=m.group("name"),
                type=m.group("type").strip(),
                modifiers=modifiers,
                javadoc=self._clean_javadoc(m.group("javadoc") or ""),
                annotations=self._parse_annotations(m.group("annotations") or ""),
                default_val=(m.group("default") or "").strip() or None,
            ))
        return fields

    def _extract_methods(self, body: str, class_name: str) -> List[JavaMethod]:
        methods = []
        seen_sigs = set()

        for m in self.METHOD_PAT.finditer(body):
            name = m.group("name")
            # Skip constructors (handled separately) and common noise
            if name == class_name:
                continue
            if name in ("if", "while", "for", "switch", "catch", "return"):
                continue

            modifiers   = self._parse_modifiers(m.group("modifiers") or "")
            return_type = m.group("return_type").strip()
            annotations = self._parse_annotations(m.group("annotations") or "")
            javadoc     = self._clean_javadoc(m.group("javadoc") or "")
            params_raw  = m.group("params") or ""
            throws_raw  = m.group("throws") or ""
            generics    = m.group("generics")

            # Skip private / package-private unless it's a test
            if "private" in modifiers:
                continue

            params = self._parse_params(params_raw)
            throws = [t.strip() for t in throws_raw.split(",") if t.strip()]

            sig = f"{name}({params_raw.strip()})"
            if sig in seen_sigs:
                continue
            seen_sigs.add(sig)

            method = JavaMethod(
                name=name,
                return_type=return_type,
                params=params,
                javadoc=javadoc,
                annotations=annotations,
                throws=throws,
                modifiers=modifiers,
                is_static="static" in modifiers,
                is_default="default" in modifiers,
                generics=generics.strip() if generics else None,
                raw_signature=f"{return_type} {name}({params_raw.strip()})",
            )
            methods.append(method)

        return methods

    def _extract_constructors(self, body: str, class_name: str) -> List[JavaMethod]:
        pattern = re.compile(
            rf"(?P<javadoc>/\*\*.*?\*/\s*)?"
            rf"(?P<annotations>(?:@\w+(?:\([^)]*\))?\s*)*)"
            rf"(?P<modifiers>(?:public|protected)\s+)"
            rf"{re.escape(class_name)}\s*"
            rf"\((?P<params>[^)]*)\)\s*"
            rf"(?:throws\s+(?P<throws>[\w, .]+))?\s*\{{",
            re.DOTALL,
        )
        constructors = []
        for m in pattern.finditer(body):
            params = self._parse_params(m.group("params") or "")
            constructors.append(JavaMethod(
                name=class_name,
                return_type="",
                params=params,
                javadoc=self._clean_javadoc(m.group("javadoc") or ""),
                annotations=self._parse_annotations(m.group("annotations") or ""),
                modifiers=self._parse_modifiers(m.group("modifiers") or ""),
                throws=[t.strip() for t in (m.group("throws") or "").split(",") if t.strip()],
                raw_signature=f"{class_name}({(m.group('params') or '').strip()})",
            ))
        return constructors

    def _extract_enum_values(self, body: str) -> List[str]:
        values = []
        for m in self.ENUM_VALUE_PAT.finditer(body):
            val = m.group(1)
            if val not in ("class", "interface", "enum", "public", "private", "protected"):
                values.append(val)
        return values

    def _extract_inner_class_names(self, body: str) -> List[str]:
        names = []
        for m in self.CLASS_PAT.finditer(body):
            names.append(m.group("name"))
        return names

    def _parse_params(self, params_raw: str) -> List[JavaParam]:
        if not params_raw.strip():
            return []
        params = []
        # Split on commas not inside generics
        parts = self._split_params(params_raw)
        for part in parts:
            part = part.strip()
            if not part:
                continue
            is_final   = "final" in part
            is_varargs = "..." in part
            part = part.replace("final", "").replace("...", "").strip()

            # Extract annotations
            ann = None
            ann_match = re.match(r"(@\w+(?:\([^)]*\))?\s+)+", part)
            if ann_match:
                ann  = ann_match.group().strip()
                part = part[ann_match.end():].strip()

            # Split type and name (last token is name)
            tokens = part.rsplit(None, 1)
            if len(tokens) == 2:
                params.append(JavaParam(
                    type=tokens[0].strip(),
                    name=tokens[1].strip(),
                    is_varargs=is_varargs,
                    is_final=is_final,
                    annotation=ann,
                ))
            elif len(tokens) == 1:
                params.append(JavaParam(type=tokens[0], name="arg"))
        return params

    def _split_params(self, params: str) -> List[str]:
        """Split parameter list on commas, respecting generic angle brackets."""
        parts, current, depth = [], [], 0
        for ch in params:
            if ch == "<":
                depth += 1
            elif ch == ">":
                depth -= 1
            elif ch == "," and depth == 0:
                parts.append("".join(current))
                current = []
                continue
            current.append(ch)
        if current:
            parts.append("".join(current))
        return parts

    def _parse_modifiers(self, raw: str) -> List[str]:
        known = {"public","protected","private","static","final","abstract",
                 "synchronized","native","default","strictfp","volatile","transient",
                 "sealed","non-sealed"}
        return [t for t in raw.split() if t in known]

    def _parse_annotations(self, raw: str) -> List[str]:
        return self.ANNOTATION_PAT.findall(raw)

    def _clean_javadoc(self, raw: str) -> str:
        if not raw:
            return ""
        # Strip /** */ markers and leading * on each line
        cleaned = re.sub(r"^\s*/\*\*", "", raw)
        cleaned = re.sub(r"\*/\s*$", "", cleaned)
        cleaned = re.sub(r"^\s*\*\s?", "", cleaned, flags=re.MULTILINE)
        return cleaned.strip()

    def _strip_string_literals(self, source: str) -> str:
        """Replace string contents with placeholders to avoid false matches."""
        return re.sub(r'"(?:[^"\\]|\\.)*"', '""', source)

    def _strip_single_line_comments(self, source: str) -> str:
        return re.sub(r"(?m)//[^\n]*", "", source)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — Test class usage extractor
# ─────────────────────────────────────────────────────────────────────────────

class TestUsageExtractor:
    """
    Mines test classes for real SDK usage patterns.
    Extracts method chains, SQL equivalents from comments, and
    complete test method bodies as usage examples.
    """

    # Method chain: series of .method() calls
    CHAIN_STEP_PAT = re.compile(r"\.(\w+)\s*\([^)]*\)")

    # SQL hints in comments near test code
    SQL_COMMENT_PAT = re.compile(
        r"//\s*(?:SQL[:\s]|equivalent[:\s]|maps to[:\s])?\s*"
        r"(SELECT.*?$|(?:LEFT|INNER|RIGHT)?\s*JOIN.*?$|GROUP BY.*?$)",
        re.IGNORECASE | re.MULTILINE,
    )

    # @Test method extractor
    TEST_METHOD_PAT = re.compile(
        r"@Test[^}]*?(?:public|void)\s+(?:void\s+)?(\w+)\s*\([^)]*\)\s*\{",
        re.DOTALL,
    )

    # Common test description annotations
    DISPLAY_NAME_PAT = re.compile(r'@DisplayName\s*\(\s*"([^"]+)"\s*\)')

    def extract(
        self,
        java_class: JavaClass,
        raw_source: str,
        sdk_class_names: Set[str],
    ) -> List[UsagePattern]:
        if not java_class.is_test_class:
            return []

        patterns = []
        source_clean = re.sub(r'"(?:[^"\\]|\\.)*"', '""', raw_source)

        for test_method in java_class.methods:
            if not self._is_test_method(test_method):
                continue

            # Extract method body
            body = self._extract_method_body(raw_source, test_method.name)
            if not body or len(body) < 30:
                continue

            # Extract chaining sequences
            chains = self._extract_chains(body)

            # Find SDK classes referenced
            used_classes = [c for c in sdk_class_names if c in body]

            # Find methods called
            all_methods = re.findall(r"\.(\w+)\s*\(", body)
            used_methods = list(dict.fromkeys(all_methods))  # dedupe preserving order

            # SQL equivalent from comment
            sql_eq = self._find_sql_equivalent(body)

            # Description from display name or method name
            description = self._get_description(raw_source, test_method.name)

            # Build a clean snippet (cap at 60 lines)
            snippet_lines = body.strip().split("\n")[:60]
            snippet = "\n".join(snippet_lines)

            pattern = UsagePattern(
                source_file=java_class.file_path,
                test_method=test_method.name,
                description=description,
                code_snippet=snippet,
                classes_used=used_classes,
                methods_used=used_methods,
                chain_sequence=chains[0].steps if chains else [],
                sql_equivalent=sql_eq,
                tags=self._infer_tags(test_method.name, body),
            )
            patterns.append(pattern)

        return patterns

    def extract_method_chains(
        self,
        raw_source: str,
        file_path: str,
        sdk_class_names: Set[str],
    ) -> List[MethodChain]:
        """Find all fluent method chain sequences in the file."""
        chains = []

        # Look for variable.method().method().method() patterns
        # spanning multiple lines
        chain_block_pat = re.compile(
            r"(\w+)\s*\n?\s*(?:\.\w+\s*\([^)]*\)\s*\n?\s*){2,}",
            re.DOTALL,
        )

        for m in chain_block_pat.finditer(raw_source):
            block  = m.group()
            steps  = re.findall(r"\.(\w+)\s*\(", block)
            if len(steps) < 2:
                continue

            start_var = m.group(1)

            # Determine start class from context
            start_class = self._infer_start_class(raw_source, start_var, sdk_class_names)

            # Grab surrounding context (3 lines either side)
            ctx_start = max(0, raw_source.rfind("\n", 0, m.start()) - 200)
            ctx_end   = min(len(raw_source), m.end() + 200)
            context   = raw_source[ctx_start:ctx_end].strip()

            chains.append(MethodChain(
                start_class=start_class or start_var,
                steps=[f".{s}()" for s in steps],
                source_file=file_path,
                context=context[:400],
            ))

        return chains

    def _is_test_method(self, method: JavaMethod) -> bool:
        return (
            "Test" in method.annotations
            or "ParameterizedTest" in method.annotations
            or method.name.startswith("test")
            or method.name.startswith("should")
            or method.name.startswith("given")
            or method.name.startswith("when")
            or method.name.startswith("verify")
        )

    def _extract_method_body(self, source: str, method_name: str) -> Optional[str]:
        pat = re.compile(
            rf"\b{re.escape(method_name)}\s*\([^)]*\)\s*(?:throws\s+[\w, .]+\s*)?\{{",
            re.DOTALL,
        )
        m = pat.search(source)
        if not m:
            return None

        start  = source.find("{", m.start())
        depth, pos = 0, start
        while pos < len(source):
            if source[pos] == "{":
                depth += 1
            elif source[pos] == "}":
                depth -= 1
                if depth == 0:
                    return source[start + 1: pos]
            pos += 1
        return None

    def _extract_chains(self, body: str) -> List[MethodChain]:
        chains = []
        for m in re.finditer(r"(\w+)(?:\.\w+\([^)]*\)){2,}", body):
            steps = re.findall(r"\.(\w+)\(", m.group())
            if steps:
                chains.append(MethodChain(
                    start_class=m.group(1),
                    steps=[f".{s}()" for s in steps],
                    source_file="",
                    context=m.group()[:200],
                ))
        return chains

    def _find_sql_equivalent(self, body: str) -> Optional[str]:
        m = self.SQL_COMMENT_PAT.search(body)
        if m:
            return m.group(1).strip()
        # Look for SQL-shaped comments
        sql_like = re.search(
            r"//[^\n]*(SELECT|JOIN|GROUP BY|WHERE|HAVING)[^\n]*",
            body, re.IGNORECASE
        )
        if sql_like:
            return re.sub(r"^//\s*", "", sql_like.group()).strip()
        return None

    def _get_description(self, source: str, method_name: str) -> str:
        # Try @DisplayName before the method
        dn = self.DISPLAY_NAME_PAT.search(source[:source.find(method_name) + len(method_name)])
        if dn:
            return dn.group(1)
        # Convert camelCase / snake_case method name to description
        desc = re.sub(r"([A-Z])", r" \1", method_name)
        desc = desc.replace("_", " ").strip()
        return desc.lower()

    def _infer_tags(self, method_name: str, body: str) -> List[str]:
        tags = []
        combined = (method_name + " " + body).lower()
        tag_map = {
            "join":         ["join"],
            "group":        ["aggregation"],
            "window":       ["window_function"],
            "partition":    ["window_function"],
            "filter":       ["filter"],
            "aggregate":    ["aggregation"],
            "union":        ["union"],
            "sort":         ["sort"],
            "select":       ["projection"],
            "map":          ["transform"],
            "flatmap":      ["transform"],
            "repartition":  ["repartition"],
            "broadcast":    ["broadcast_join"],
            "cache":        ["caching"],
            "clv":          ["business_logic"],
            "rfm":          ["business_logic"],
            "churn":        ["business_logic"],
        }
        for keyword, tag_list in tag_map.items():
            if keyword in combined:
                tags.extend(tag_list)
        return list(dict.fromkeys(tags))

    def _infer_start_class(
        self,
        source: str,
        var_name: str,
        sdk_classes: Set[str],
    ) -> Optional[str]:
        """Try to find the declared type of var_name near its usage."""
        pat = re.compile(
            rf"(?:final\s+)?(\w+(?:<[^>]+>)?)\s+{re.escape(var_name)}\s*[=;]"
        )
        m = pat.search(source)
        if m:
            declared_type = m.group(1)
            for cls in sdk_classes:
                if cls in declared_type or declared_type in cls:
                    return cls
            return declared_type
        return None


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — Hierarchy and relationship builder
# ─────────────────────────────────────────────────────────────────────────────

class HierarchyBuilder:
    """Builds class hierarchy, detects entry points, and finds builder classes."""

    def build(self, classes: Dict[str, JavaClass]) -> Tuple[Dict, List[str], List[str]]:
        """
        Returns:
            hierarchy    : {parent_class → [child_classes]}
            builders     : list of class names that follow Builder pattern
            entry_points : classes likely to be SDK entry points
        """
        hierarchy: Dict[str, List[str]] = defaultdict(list)

        for name, cls in classes.items():
            if cls.extends:
                parent = cls.extends.split("<")[0].strip()  # strip generics
                hierarchy[parent].append(name)
            for iface in cls.implements:
                iface_clean = iface.split("<")[0].strip()
                hierarchy[iface_clean].append(name)

        # Detect builder classes
        builders = []
        for name, cls in classes.items():
            fluent_count = sum(1 for m in cls.methods if m.is_builder_step)
            if (
                "Builder" in name
                or fluent_count >= 3
                or any("Builder" in a for a in cls.annotations)
            ):
                builders.append(name)

        # Detect likely entry points:
        # - not extended by others
        # - has static factory methods (create/builder/of/newInstance)
        # - not a test, not an inner/private class
        all_children = {child for children in hierarchy.values() for child in children}
        entry_points = []
        factory_names = {"create", "builder", "of", "newInstance", "getInstance", "build", "from"}

        for name, cls in classes.items():
            if cls.is_test_class:
                continue
            if "private" in cls.modifiers:
                continue
            has_factory = any(
                m.is_static and m.name.lower() in factory_names
                for m in cls.methods
            )
            is_leaf      = name not in all_children
            is_public    = "public" in cls.modifiers or not cls.modifiers
            if is_public and (has_factory or (is_leaf and len(cls.methods) > 3)):
                entry_points.append(name)

        return dict(hierarchy), builders, entry_points


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — SQL mapping extractor
# ─────────────────────────────────────────────────────────────────────────────

class SQLMappingExtractor:
    """
    Scans Javadoc and test comments for SQL-to-SDK mappings.
    Extracts explicit mappings like "@sql SELECT ... @sdk builder.select(...)"
    and implicit ones from method naming.
    """

    SQL_OPS = {
        "select":       "projection",
        "where":        "filter",
        "join":         "join",
        "left join":    "left_join",
        "inner join":   "inner_join",
        "group by":     "aggregation",
        "order by":     "sort",
        "having":       "post_filter",
        "union":        "union",
        "union all":    "union_all",
        "distinct":     "distinct",
        "limit":        "limit",
        "partition by": "window_partition",
        "over":         "window_function",
        "row_number":   "row_number",
        "rank":         "rank",
        "sum":          "sum_aggregation",
        "count":        "count_aggregation",
        "avg":          "avg_aggregation",
        "max":          "max_aggregation",
        "min":          "min_aggregation",
        "case when":    "conditional",
        "coalesce":     "null_handling",
        "cast":         "type_cast",
    }

    def extract(self, classes: Dict[str, JavaClass]) -> List[Dict]:
        mappings = []

        for class_name, cls in classes.items():
            # From class-level Javadoc
            if cls.javadoc:
                m = self._extract_from_javadoc(cls.javadoc, class_name, None)
                if m:
                    mappings.extend(m)

            for method in cls.methods:
                if not method.javadoc:
                    continue
                m = self._extract_from_javadoc(method.javadoc, class_name, method.name)
                if m:
                    mappings.extend(m)

                # Infer from method name + SQL ops
                for sql_op, category in self.SQL_OPS.items():
                    if sql_op.replace(" ", "").lower() in method.name.lower():
                        mappings.append({
                            "sql_operation": sql_op,
                            "category":      category,
                            "sdk_class":     class_name,
                            "sdk_method":    method.name,
                            "signature":     method.raw_signature,
                            "confidence":    "inferred",
                            "source":        "method_name",
                        })

        # Deduplicate on (sql_op, sdk_class, sdk_method)
        seen = set()
        unique = []
        for m in mappings:
            key = (m.get("sql_operation"), m.get("sdk_class"), m.get("sdk_method"))
            if key not in seen:
                seen.add(key)
                unique.append(m)
        return unique

    def _extract_from_javadoc(
        self,
        javadoc: str,
        class_name: str,
        method_name: Optional[str],
    ) -> List[Dict]:
        mappings = []
        javadoc_lower = javadoc.lower()

        for sql_op, category in self.SQL_OPS.items():
            if sql_op in javadoc_lower:
                mappings.append({
                    "sql_operation": sql_op,
                    "category":      category,
                    "sdk_class":     class_name,
                    "sdk_method":    method_name,
                    "javadoc_hint":  javadoc[:200].strip(),
                    "confidence":    "documented",
                    "source":        "javadoc",
                })
        return mappings


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5 — Chunker for vector DB ingestion
# ─────────────────────────────────────────────────────────────────────────────

class VectorDBChunker:
    """
    Produces chunks optimised for vector DB storage and retrieval.

    Chunking strategy:
      - One chunk per class (class-level overview + fields + enum values)
      - One chunk per public method (signature + Javadoc + params)
      - One chunk per usage pattern (test code + description + SQL equivalent)
      - One chunk per SQL mapping
      - One chunk per builder/fluent chain

    Each chunk has rich metadata for hybrid retrieval (filter by class,
    operation type, sql_keyword, etc.)
    """

    def chunk_class(self, cls: JavaClass) -> Dict:
        text_parts = [
            f"CLASS: {cls.qualified_name}",
            f"Kind: {cls.kind}",
        ]
        if cls.extends:
            text_parts.append(f"Extends: {cls.extends}")
        if cls.implements:
            text_parts.append(f"Implements: {', '.join(cls.implements)}")
        if cls.javadoc:
            text_parts.append(f"Description: {cls.javadoc[:500]}")
        if cls.enum_values:
            text_parts.append(f"Values: {', '.join(cls.enum_values)}")
        if cls.fields:
            field_strs = [f"  {f.type} {f.name}" for f in cls.fields[:20]]
            text_parts.append("Fields:\n" + "\n".join(field_strs))

        return {
            "chunk_id":   self._id(f"class:{cls.qualified_name}"),
            "chunk_type": "class_overview",
            "text":       "\n".join(text_parts),
            "metadata": {
                "class_name":      cls.name,
                "qualified_name":  cls.qualified_name,
                "package":         cls.package,
                "kind":            cls.kind,
                "extends":         cls.extends,
                "implements":      cls.implements,
                "is_test":         cls.is_test_class,
                "has_builder":     any(m.is_builder_step for m in cls.methods),
                "method_count":    len(cls.methods),
                "annotations":     cls.annotations,
            },
        }

    def chunk_method(self, cls: JavaClass, method: JavaMethod) -> Dict:
        params_str = ", ".join(
            f"{'...' if p.is_varargs else ''}{p.type} {p.name}"
            for p in method.params
        )
        sig = f"{method.return_type} {method.name}({params_str})"
        if method.throws:
            sig += f" throws {', '.join(method.throws)}"

        text_parts = [
            f"METHOD: {cls.name}.{method.name}",
            f"Signature: {sig}",
            f"Return type: {method.return_type}",
        ]
        if method.params:
            text_parts.append("Parameters:")
            for p in method.params:
                text_parts.append(f"  {p.type} {p.name}{'  (varargs)' if p.is_varargs else ''}")
        if method.javadoc:
            text_parts.append(f"Description: {method.javadoc[:600]}")
        if method.throws:
            text_parts.append(f"Throws: {', '.join(method.throws)}")
        if method.is_builder_step:
            text_parts.append("Note: Returns builder (fluent chain step)")
        if method.is_static:
            text_parts.append("Note: Static factory/utility method")
        if method.annotations:
            text_parts.append(f"Annotations: {', '.join(method.annotations)}")

        # SQL keyword hints derived from method name
        sql_hints = self._infer_sql_keywords(method.name, method.javadoc or "")

        return {
            "chunk_id":   self._id(f"method:{cls.qualified_name}.{method.name}:{params_str}"),
            "chunk_type": "method",
            "text":       "\n".join(text_parts),
            "metadata": {
                "class_name":      cls.name,
                "qualified_name":  cls.qualified_name,
                "package":         cls.package,
                "method_name":     method.name,
                "return_type":     method.return_type,
                "param_types":     [p.type for p in method.params],
                "param_count":     len(method.params),
                "is_static":       method.is_static,
                "is_builder_step": method.is_builder_step,
                "is_default":      method.is_default,
                "throws":          method.throws,
                "annotations":     method.annotations,
                "sql_keywords":    sql_hints,
            },
        }

    def chunk_usage_pattern(self, pattern: UsagePattern) -> Dict:
        text_parts = [
            f"USAGE EXAMPLE: {pattern.description}",
        ]
        if pattern.sql_equivalent:
            text_parts.append(f"SQL equivalent: {pattern.sql_equivalent}")
        if pattern.chain_sequence:
            text_parts.append(f"Method chain: {' → '.join(pattern.chain_sequence)}")
        text_parts.append(f"SDK classes used: {', '.join(pattern.classes_used)}")
        text_parts.append(f"Code:\n{pattern.code_snippet}")

        return {
            "chunk_id":   self._id(f"usage:{pattern.source_file}:{pattern.test_method}"),
            "chunk_type": "usage_example",
            "text":       "\n".join(text_parts),
            "metadata": {
                "test_method":     pattern.test_method,
                "source_file":     pattern.source_file,
                "classes_used":    pattern.classes_used,
                "methods_used":    pattern.methods_used[:15],
                "chain_length":    len(pattern.chain_sequence),
                "has_sql_equiv":   pattern.sql_equivalent is not None,
                "tags":            pattern.tags,
                "sql_keywords":    pattern.tags,
            },
        }

    def chunk_sql_mapping(self, mapping: Dict) -> Dict:
        text = (
            f"SQL MAPPING\n"
            f"SQL operation : {mapping['sql_operation']}\n"
            f"SDK class     : {mapping['sdk_class']}\n"
            f"SDK method    : {mapping.get('sdk_method', 'N/A')}\n"
            f"Signature     : {mapping.get('signature', '')}\n"
        )
        if mapping.get("javadoc_hint"):
            text += f"Notes: {mapping['javadoc_hint']}\n"

        return {
            "chunk_id":   self._id(f"sqlmap:{mapping['sql_operation']}:{mapping['sdk_class']}:{mapping.get('sdk_method')}"),
            "chunk_type": "sql_mapping",
            "text":       text,
            "metadata": {
                "sql_operation": mapping["sql_operation"],
                "category":      mapping.get("category"),
                "sdk_class":     mapping["sdk_class"],
                "sdk_method":    mapping.get("sdk_method"),
                "confidence":    mapping.get("confidence", "unknown"),
                "sql_keywords":  [mapping["sql_operation"]],
            },
        }

    def chunk_builder_chain(self, cls: JavaClass) -> Optional[Dict]:
        builder_methods = [m for m in cls.methods if m.is_builder_step]
        if len(builder_methods) < 2:
            return None

        steps = "\n".join(
            f"  .{m.name}({', '.join(p.type + ' ' + p.name for p in m.params)})"
            f"{'  → ' + m.javadoc[:80] if m.javadoc else ''}"
            for m in builder_methods
        )

        text = (
            f"BUILDER CHAIN: {cls.name}\n"
            f"Description: {cls.javadoc[:300] if cls.javadoc else ''}\n"
            f"Fluent steps (can be chained in sequence):\n{steps}\n"
            f"Usage pattern: new {cls.name}()\n"
            + "\n".join(f"    .{m.name}(...)" for m in builder_methods[:8])
        )

        return {
            "chunk_id":   self._id(f"builder:{cls.qualified_name}"),
            "chunk_type": "builder_chain",
            "text":       text,
            "metadata": {
                "class_name":    cls.name,
                "qualified_name": cls.qualified_name,
                "package":       cls.package,
                "chain_length":  len(builder_methods),
                "method_names":  [m.name for m in builder_methods],
                "sql_keywords":  ["builder", "fluent", "chain"],
            },
        }

    def _id(self, raw: str) -> str:
        return hashlib.md5(raw.encode()).hexdigest()[:16]

    def _infer_sql_keywords(self, method_name: str, javadoc: str) -> List[str]:
        combined = (method_name + " " + javadoc).lower()
        keyword_map = {
            "join":        ["JOIN", "LEFT JOIN", "INNER JOIN", "ON"],
            "filter":      ["WHERE", "FILTER"],
            "select":      ["SELECT"],
            "group":       ["GROUP BY"],
            "aggregate":   ["GROUP BY", "SUM", "COUNT", "AVG"],
            "sort":        ["ORDER BY"],
            "partition":   ["PARTITION BY"],
            "window":      ["OVER", "PARTITION BY"],
            "union":       ["UNION"],
            "distinct":    ["DISTINCT"],
            "limit":       ["LIMIT", "TOP"],
            "rank":        ["RANK", "ROW_NUMBER", "DENSE_RANK"],
            "lag":         ["LAG", "LEAD"],
            "sum":         ["SUM"],
            "count":       ["COUNT"],
            "avg":         ["AVG"],
            "max":         ["MAX"],
            "min":         ["MIN"],
            "coalesce":    ["COALESCE", "ISNULL"],
            "cast":        ["CAST", "CONVERT"],
            "case":        ["CASE WHEN"],
        }
        keywords = []
        for term, sql_kws in keyword_map.items():
            if term in combined:
                keywords.extend(sql_kws)
        return list(dict.fromkeys(keywords))


# ─────────────────────────────────────────────────────────────────────────────
# STEP 6 — Text report generator
# ─────────────────────────────────────────────────────────────────────────────

class ReportGenerator:

    def generate_api_surface(self, kb: SDKKnowledgeBase) -> str:
        lines = [
            "=" * 80,
            "SDK API SURFACE REFERENCE",
            "Auto-generated by java_sdk_crawler.py",
            "=" * 80,
            "",
        ]

        # Entry points first
        if kb.entry_points:
            lines += ["━" * 40, "ENTRY POINTS / MAIN CLASSES", "━" * 40]
            for ep in sorted(kb.entry_points):
                if ep in kb.classes:
                    lines.append(f"  {ep}  ({kb.classes[ep].package})")
            lines.append("")

        # Builder classes
        if kb.builder_classes:
            lines += ["━" * 40, "BUILDER / FLUENT CLASSES", "━" * 40]
            for b in sorted(kb.builder_classes):
                lines.append(f"  {b}")
            lines.append("")

        # Full class reference
        lines += ["━" * 40, "FULL CLASS REFERENCE", "━" * 40]
        for name in sorted(kb.classes.keys()):
            cls = kb.classes[name]
            if cls.is_test_class:
                continue
            lines.append(f"\n{'─' * 60}")
            lines.append(f"  {cls.kind.upper()}: {cls.qualified_name}")
            if cls.extends:
                lines.append(f"  Extends    : {cls.extends}")
            if cls.implements:
                lines.append(f"  Implements : {', '.join(cls.implements)}")
            if cls.javadoc:
                lines.append(f"  Description: {cls.javadoc[:300]}")
            if cls.enum_values:
                lines.append(f"  Values     : {', '.join(cls.enum_values)}")
            if cls.methods:
                lines.append(f"  Methods ({len(cls.methods)}):")
                for m in sorted(cls.methods, key=lambda x: x.name):
                    params_str = ", ".join(
                        f"{'...' if p.is_varargs else ''}{p.type} {p.name}"
                        for p in m.params
                    )
                    static_tag   = "[static] " if m.is_static else ""
                    builder_tag  = " → builder" if m.is_builder_step else ""
                    lines.append(f"    {static_tag}{m.return_type} {m.name}({params_str}){builder_tag}")
                    if m.javadoc:
                        lines.append(f"       └─ {m.javadoc[:120]}")

        return "\n".join(lines)

    def generate_usage_report(self, kb: SDKKnowledgeBase) -> str:
        lines = [
            "=" * 80,
            "SDK USAGE PATTERNS  (mined from test classes)",
            "=" * 80, "",
        ]
        for i, p in enumerate(kb.usage_patterns, 1):
            lines.append(f"\n[{i}] {p.description}")
            lines.append(f"    Source : {Path(p.source_file).name}::{p.test_method}")
            if p.sql_equivalent:
                lines.append(f"    SQL    : {p.sql_equivalent}")
            if p.chain_sequence:
                lines.append(f"    Chain  : {' → '.join(p.chain_sequence)}")
            if p.tags:
                lines.append(f"    Tags   : {', '.join(p.tags)}")
            lines.append("    Code:")
            for code_line in p.code_snippet.split("\n")[:20]:
                lines.append(f"      {code_line}")
        return "\n".join(lines)

    def generate_sql_mapping_table(self, kb: SDKKnowledgeBase) -> str:
        lines = [
            "=" * 80,
            "SQL → SDK MAPPING TABLE",
            "=" * 80,
            f"{'SQL Operation':<25} {'SDK Class':<35} {'SDK Method':<30} {'Confidence'}",
            "─" * 100,
        ]
        for m in sorted(kb.sql_mappings, key=lambda x: x["sql_operation"]):
            lines.append(
                f"{m['sql_operation']:<25} "
                f"{m['sdk_class']:<35} "
                f"{str(m.get('sdk_method','')):<30} "
                f"{m.get('confidence','')}"
            )
        return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 7 — Main crawler orchestrator
# ─────────────────────────────────────────────────────────────────────────────

class SDKCrawler:

    def __init__(
        self,
        sdk_root:        Path,
        test_root:       Optional[Path],
        output_dir:      Path,
        package_filter:  Optional[str] = None,
        verbose:         bool = False,
    ):
        self.sdk_root       = sdk_root
        self.test_root      = test_root
        self.output_dir     = output_dir
        self.package_filter = package_filter
        self.verbose        = verbose

        self.parser           = JavaSourceParser()
        self.test_extractor   = TestUsageExtractor()
        self.hierarchy_builder= HierarchyBuilder()
        self.sql_extractor    = SQLMappingExtractor()
        self.chunker          = VectorDBChunker()
        self.reporter         = ReportGenerator()

        self.kb = SDKKnowledgeBase()

    def run(self) -> SDKKnowledgeBase:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        chunks_dir = self.output_dir / "sdk_chunks"
        chunks_dir.mkdir(exist_ok=True)

        # ── 1. Crawl SDK source ────────────────────────────────────────────────
        log.info("Crawling SDK source: %s", self.sdk_root)
        sdk_files = list(self.sdk_root.rglob("*.java"))
        log.info("Found %d Java source files", len(sdk_files))

        for f in sdk_files:
            if self.package_filter and self.package_filter not in str(f):
                continue
            cls = self.parser.parse_file(f, is_test=False)
            if cls:
                self.kb.classes[cls.name] = cls
                self.kb.package_map.setdefault(cls.package, []).append(cls.name)
                if self.verbose:
                    log.debug("Parsed SDK class: %s (%d methods)", cls.name, len(cls.methods))

        log.info("Parsed %d SDK classes", len(self.kb.classes))

        # ── 2. Crawl test classes ──────────────────────────────────────────────
        if self.test_root and self.test_root.exists():
            log.info("Crawling test classes: %s", self.test_root)
            test_files = list(self.test_root.rglob("*.java"))
            log.info("Found %d test files", len(test_files))

            sdk_class_names = set(self.kb.classes.keys())

            for f in test_files:
                if self.package_filter and self.package_filter not in str(f):
                    continue
                cls = self.parser.parse_file(f, is_test=True)
                if not cls:
                    continue

                raw_source = f.read_text(encoding="utf-8", errors="replace")

                # Extract usage patterns
                patterns = self.test_extractor.extract(cls, raw_source, sdk_class_names)
                self.kb.usage_patterns.extend(patterns)

                # Extract method chains
                chains = self.test_extractor.extract_method_chains(
                    raw_source, str(f), sdk_class_names
                )
                self.kb.method_chains.extend(chains)

                if self.verbose and patterns:
                    log.debug("  %s → %d usage patterns", f.name, len(patterns))

            log.info("Extracted %d usage patterns, %d method chains",
                     len(self.kb.usage_patterns), len(self.kb.method_chains))

        # ── 3. Build hierarchy + metadata ──────────────────────────────────────
        log.info("Building class hierarchy...")
        self.kb.class_hierarchy, self.kb.builder_classes, self.kb.entry_points = \
            self.hierarchy_builder.build(self.kb.classes)

        # ── 4. Extract SQL mappings ────────────────────────────────────────────
        log.info("Extracting SQL mappings...")
        self.kb.sql_mappings = self.sql_extractor.extract(self.kb.classes)
        log.info("Found %d SQL-to-SDK mappings", len(self.kb.sql_mappings))

        # ── 5. Compute stats ───────────────────────────────────────────────────
        self.kb.stats = {
            "total_classes":    len(self.kb.classes),
            "total_methods":    sum(len(c.methods) for c in self.kb.classes.values()),
            "total_interfaces": sum(1 for c in self.kb.classes.values() if c.kind == "interface"),
            "total_enums":      sum(1 for c in self.kb.classes.values() if c.kind == "enum"),
            "total_builders":   len(self.kb.builder_classes),
            "total_tests":      sum(1 for c in self.kb.classes.values() if c.is_test_class),
            "usage_patterns":   len(self.kb.usage_patterns),
            "method_chains":    len(self.kb.method_chains),
            "sql_mappings":     len(self.kb.sql_mappings),
            "entry_points":     len(self.kb.entry_points),
        }

        # ── 6. Generate chunks for vector DB ──────────────────────────────────
        log.info("Generating vector DB chunks...")
        all_chunks = []

        for cls in self.kb.classes.values():
            if cls.is_test_class:
                continue
            # Class overview chunk
            all_chunks.append(self.chunker.chunk_class(cls))

            # Per-method chunks
            for method in cls.methods:
                all_chunks.append(self.chunker.chunk_method(cls, method))

            # Builder chain chunk
            builder_chunk = self.chunker.chunk_builder_chain(cls)
            if builder_chunk:
                all_chunks.append(builder_chunk)

        for pattern in self.kb.usage_patterns:
            all_chunks.append(self.chunker.chunk_usage_pattern(pattern))

        for mapping in self.kb.sql_mappings:
            all_chunks.append(self.chunker.chunk_sql_mapping(mapping))

        log.info("Generated %d chunks total", len(all_chunks))

        # Write chunks as individual JSON files
        for chunk in all_chunks:
            chunk_file = chunks_dir / f"{chunk['chunk_id']}.json"
            chunk_file.write_text(json.dumps(chunk, indent=2), encoding="utf-8")

        # Also write all chunks as a single JSONL file (for bulk embedding)
        chunks_jsonl = self.output_dir / "sdk_chunks.jsonl"
        with chunks_jsonl.open("w", encoding="utf-8") as f:
            for chunk in all_chunks:
                f.write(json.dumps(chunk) + "\n")
        log.info("Chunks written to %s (%d lines)", chunks_jsonl, len(all_chunks))

        # ── 7. Write full knowledge base JSON ──────────────────────────────────
        log.info("Writing knowledge base JSON...")
        kb_dict = self._serialise_kb()
        kb_file = self.output_dir / "sdk_knowledge_base.json"
        kb_file.write_text(json.dumps(kb_dict, indent=2, default=str), encoding="utf-8")
        log.info("Knowledge base: %s (%.1f MB)",
                 kb_file, kb_file.stat().st_size / 1024 / 1024)

        # ── 8. Write human-readable reports ────────────────────────────────────
        log.info("Writing reports...")

        api_surface = self.reporter.generate_api_surface(self.kb)
        (self.output_dir / "sdk_api_surface.txt").write_text(api_surface, encoding="utf-8")

        usage_report = self.reporter.generate_usage_report(self.kb)
        (self.output_dir / "sdk_usage_examples.txt").write_text(usage_report, encoding="utf-8")

        sql_map_report = self.reporter.generate_sql_mapping_table(self.kb)
        (self.output_dir / "sdk_sql_mappings.txt").write_text(sql_map_report, encoding="utf-8")

        # ── 9. Print summary ───────────────────────────────────────────────────
        self._print_summary()
        return self.kb

    def _serialise_kb(self) -> Dict:
        """Serialise SDKKnowledgeBase to JSON-safe dict."""
        def serialise_class(cls: JavaClass) -> Dict:
            d = asdict(cls)
            return d

        return {
            "stats":           self.kb.stats,
            "entry_points":    self.kb.entry_points,
            "builder_classes": self.kb.builder_classes,
            "class_hierarchy": self.kb.class_hierarchy,
            "package_map":     self.kb.package_map,
            "sql_mappings":    self.kb.sql_mappings,
            "classes": {
                name: serialise_class(cls)
                for name, cls in self.kb.classes.items()
                if not cls.is_test_class
            },
            "usage_patterns": [asdict(p) for p in self.kb.usage_patterns],
            "method_chains":  [
                asdict(c) if hasattr(c, "__dataclass_fields__") else c
                for c in self.kb.method_chains
            ],
        }

    def _print_summary(self) -> None:
        s = self.kb.stats
        print("\n" + "=" * 60)
        print("SDK CRAWLER  —  SUMMARY")
        print("=" * 60)
        print(f"  Classes parsed    : {s['total_classes']}")
        print(f"  Methods extracted : {s['total_methods']}")
        print(f"  Interfaces        : {s['total_interfaces']}")
        print(f"  Enums             : {s['total_enums']}")
        print(f"  Builder classes   : {s['total_builders']}")
        print(f"  Entry points      : {s['entry_points']}")
        print(f"  Usage patterns    : {s['usage_patterns']}")
        print(f"  Method chains     : {s['method_chains']}")
        print(f"  SQL mappings      : {s['sql_mappings']}")
        print()
        print(f"  Output directory  : {self.output_dir}")
        print()
        print("  Files written:")
        for fname in [
            "sdk_knowledge_base.json",
            "sdk_api_surface.txt",
            "sdk_usage_examples.txt",
            "sdk_sql_mappings.txt",
            "sdk_chunks.jsonl",
            "sdk_chunks/  (individual JSON chunks)",
        ]:
            print(f"    • {fname}")
        print("=" * 60)

        if self.kb.entry_points:
            print("\n  Entry point classes detected:")
            for ep in sorted(self.kb.entry_points)[:10]:
                print(f"    → {ep}")

        if self.kb.builder_classes:
            print("\n  Builder / fluent classes detected:")
            for b in sorted(self.kb.builder_classes)[:10]:
                print(f"    → {b}")


# ─────────────────────────────────────────────────────────────────────────────
# Bonus: RAG query helper
# Shows how to use the output to retrieve relevant chunks for a given SQL
# ─────────────────────────────────────────────────────────────────────────────

class RAGQueryHelper:
    """
    Given a SQL operation type, retrieves the most relevant chunks
    from the knowledge base for inclusion in a Claude prompt.
    Runs without a vector DB using keyword matching on chunk metadata.
    Use this as a bridge until you have embeddings set up.
    """

    SQL_KEYWORD_MAP = {
        "JOIN":          ["join", "inner_join", "left_join"],
        "LEFT JOIN":     ["left_join", "join"],
        "GROUP BY":      ["aggregation", "group"],
        "WINDOW":        ["window_function", "partition"],
        "OVER":          ["window_function", "partition"],
        "PARTITION BY":  ["window_partition", "window_function"],
        "ORDER BY":      ["sort", "order"],
        "WHERE":         ["filter"],
        "UNION":         ["union"],
        "DISTINCT":      ["distinct"],
        "CASE WHEN":     ["conditional"],
        "ROW_NUMBER":    ["row_number", "analytical_rank"],
        "RANK":          ["rank", "analytical_rank"],
        "LAG":           ["lag", "analytical_offset"],
        "LEAD":          ["lead", "analytical_offset"],
        "SUM":           ["sum_aggregation", "aggregation"],
        "COUNT":         ["count_aggregation", "aggregation"],
        "COALESCE":      ["null_handling"],
        "CAST":          ["type_cast"],
    }

    def __init__(self, chunks_jsonl_path: str):
        self.chunks = []
        with open(chunks_jsonl_path, encoding="utf-8") as f:
            for line in f:
                self.chunks.append(json.loads(line))
        log.info("Loaded %d chunks for RAG", len(self.chunks))

    def retrieve_for_sql(
        self,
        sql_operations: List[str],
        top_k: int = 10,
        include_examples: bool = True,
    ) -> str:
        """
        Given a list of SQL operations detected in a CTE,
        return relevant SDK documentation as a formatted string
        ready to inject into a Claude prompt.
        """
        scored: List[Tuple[int, Dict]] = []

        target_categories: Set[str] = set()
        target_sql_kws: Set[str]    = set()

        for op in sql_operations:
            for kw, cats in self.SQL_KEYWORD_MAP.items():
                if kw in op.upper():
                    target_categories.update(cats)
                    target_sql_kws.add(kw)

        for chunk in self.chunks:
            meta = chunk.get("metadata", {})
            score = 0

            # Score by sql_keywords match
            chunk_kws = set(meta.get("sql_keywords", []))
            score += len(chunk_kws & target_sql_kws) * 3

            # Score by category/tags
            chunk_tags = set(meta.get("tags", []) + [meta.get("category", "")])
            score += len(chunk_tags & target_categories) * 2

            # Prefer usage examples with SQL equivalents
            if chunk.get("chunk_type") == "usage_example" and meta.get("has_sql_equiv"):
                score += 2
            if chunk.get("chunk_type") == "sql_mapping":
                score += 2
            if chunk.get("chunk_type") == "builder_chain":
                score += 1

            if score > 0:
                scored.append((score, chunk))

        # Sort by score desc, then deduplicate chunk types for variety
        scored.sort(key=lambda x: -x[0])
        seen_types: Dict[str, int] = defaultdict(int)
        selected = []

        for score, chunk in scored:
            ct = chunk["chunk_type"]
            # Allow max 4 of any one type to keep variety
            if seen_types[ct] < 4:
                selected.append(chunk)
                seen_types[ct] += 1
            if len(selected) >= top_k:
                break

        # Format as prompt-ready text
        parts = [
            f"SDK DOCUMENTATION ({len(selected)} relevant sections):",
            "─" * 60,
        ]
        for chunk in selected:
            parts.append(f"\n[{chunk['chunk_type'].upper()}]")
            parts.append(chunk["text"])
            parts.append("─" * 40)

        return "\n".join(parts)


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Crawl a Java SDK source tree and extract structured knowledge for LLM code generation",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent("""
            Examples:
              # Full crawl with tests
              python java_sdk_crawler.py \\
                  --sdk_root  /repo/sdk/src/main/java \\
                  --test_root /repo/sdk/src/test/java \\
                  --output_dir ./sdk_knowledge

              # Filter to specific package
              python java_sdk_crawler.py \\
                  --sdk_root  /repo/sdk/src/main/java \\
                  --test_root /repo/sdk/src/test/java \\
                  --output_dir ./sdk_knowledge \\
                  --package_filter com.yourcompany.sdk

              # Query the extracted chunks (after crawl)
              python java_sdk_crawler.py --query_mode \\
                  --chunks_file ./sdk_knowledge/sdk_chunks.jsonl \\
                  --sql_ops "JOIN,GROUP BY,WINDOW"
        """),
    )
    p.add_argument("--sdk_root",       help="Path to SDK main/java source root")
    p.add_argument("--test_root",      help="Path to SDK test/java source root (optional)")
    p.add_argument("--output_dir",     default="./sdk_knowledge", help="Output directory")
    p.add_argument("--package_filter", help="Only process files under this package path")
    p.add_argument("--verbose",        action="store_true")

    # Query mode (post-crawl)
    p.add_argument("--query_mode",    action="store_true", help="Query existing chunks instead of crawling")
    p.add_argument("--chunks_file",   help="Path to sdk_chunks.jsonl for query mode")
    p.add_argument("--sql_ops",       help="Comma-separated SQL operations for query mode")
    p.add_argument("--top_k",         type=int, default=10)

    return p.parse_args()


def main() -> None:
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # ── Query mode ─────────────────────────────────────────────────────────────
    if args.query_mode:
        if not args.chunks_file or not args.sql_ops:
            print("--query_mode requires --chunks_file and --sql_ops")
            return
        helper = RAGQueryHelper(args.chunks_file)
        ops    = [op.strip() for op in args.sql_ops.split(",")]
        result = helper.retrieve_for_sql(ops, top_k=args.top_k)
        print(result)
        return

    # ── Crawl mode ─────────────────────────────────────────────────────────────
    if not args.sdk_root:
        print("--sdk_root is required for crawl mode")
        return

    sdk_root  = Path(args.sdk_root)
    test_root = Path(args.test_root) if args.test_root else None
    out_dir   = Path(args.output_dir)

    if not sdk_root.exists():
        log.error("SDK root not found: %s", sdk_root)
        return

    crawler = SDKCrawler(
        sdk_root=sdk_root,
        test_root=test_root,
        output_dir=out_dir,
        package_filter=args.package_filter,
        verbose=args.verbose,
    )
    crawler.run()


if __name__ == "__main__":
    main()
