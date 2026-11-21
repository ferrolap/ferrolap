#!/usr/bin/env bash
# Benchmark license guard for local and project-manager checks.
# Keep it out of CI until CI is approved.
# Requires Python 3.9+ (Path.is_relative_to). Run with --self-test for synthetic cases.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - "$@" <<'PY'
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import tempfile

# P9: add verified upstream SHA-256 digests at benchmark version freeze.
# Keys are lowercase hex digests, values identify the upstream artifacts.
UPSTREAM_SHA256 = {}

TABLE_NAMES = r"lineitem|orders|customer|supplier|part|partsupp|nation|region|lineorder|date|dates"
DATA_FILE = re.compile(
    rf"(?:{TABLE_NAMES})\.tbl(?:\.\d+)?(?:\.(?:gz|zst))?"
    r"|hits(?:_\d+)?\.(?:parquet|tsv|csv)(?:\.(?:gz|zst))?"
)
TABLE_EXPORT = re.compile(rf"(?:{TABLE_NAMES})(?:_\d+)?\.(?:parquet|csv|tsv)(?:\.(?:gz|zst))?")
ANSWER_FILE = re.compile(
    r"(?:q?\d+(?:\.\d+)?|answers|results)\.(?:ans|out|result|answer|csv|tsv|txt|json)"
)
TPCHGEN_ANSWER = re.compile(r"answers(?:_[a-z0-9_]+)?\.rs")
TPCH_QUERY = re.compile(r"q(?:[1-9]|1[0-9]|2[0-2])\.(?:sql|slt)")
SSB_QUERY = re.compile(r"q[1-4]\.[1-3]\.sql")
TPC_LICENSE = re.compile(rb"(?im)^[ \t]*(?:[-#*]+[ \t]*)?TPC END USER LICENSE AGREEMENT\b")
SQL_START = re.compile(rb"(?im)(?:^|(?<=;))[ \t]*(?:select|with)\b")
DDL_START = re.compile(rb"(?im)(?:^|(?<=;))[ \t]*create\s+table\b")
MARKDOWN_FENCE = re.compile(rb"(?m)^ {0,3}(`{3,}(?!`)|~{3,}(?!~))([^\r\n]*)\r?$")
MARKDOWN_QUOTE = re.compile(rb"^ {0,3}> ?")
MARKDOWN_INDENT = re.compile(rb" *")
MARKDOWN_LIST = re.compile(rb"^ {0,3}([-+*]|[0-9]{1,9}[.)])(?=[ \t\r\n]|$)")
MARKDOWN_ATX = re.compile(rb"^ {0,3}#{1,6}(?=[ \t\r\n]|$)")
MARKDOWN_SETEXT = re.compile(rb"^ {0,3}(?:=+|-+)[ \t]*$")
MARKDOWN_BREAK = re.compile(rb"^ {0,3}(?:(?:-[ \t]*){3,}|(?:\*[ \t]*){3,}|(?:_[ \t]*){3,})$")
SQL_FENCE_LANGUAGES = {b"sql", b"mysql", b"postgresql", b"sqlite"}
SQL_MARKER = re.compile(rb"""--|#|/\*|['"`]""")
IDENTIFIER = re.compile(rb"[a-zA-Z0-9_]+")
SQL_QUOTE_END = {
    quote: re.compile(rb"\\[\s\S]|" + quote * 2 + rb"|(" + quote + rb")")
    for quote in (b"'", b'"', b"`")
}
DATA_HEADER = re.compile(
    rb'[\w"]+(?P<separator>[,\t|])[\w"]+(?:(?P=separator)[\w"]+)*(?P=separator)?\r?\n'
)
# Short schema identifiers identify SQL snippets even after a file is renamed.
QUERY_COLUMNS = (
    ("TPC-H", re.compile(rb"\b(?:l_shipdate|l_extendedprice|l_orderkey|l_shipmode|"
                         rb"o_orderdate|o_orderpriority|ps_supplycost|p_partkey|"
                         rb"c_mktsegment|s_suppkey|n_nationkey|r_regionkey)\b", re.I)),
    ("SSB", re.compile(rb"\b(?:lo_revenue|lo_extendedprice|lo_orderdate|lo_discount|"
                       rb"lo_supplycost|d_yearmonthnum|p_brand1|lo_quantity)\b", re.I)),
    ("ClickBench", re.compile(rb"\b(?:advengineid|searchphrase|counterid|resolutionwidth|"
                              rb"clientip|urlresolution|watchid|isrefresh)\b", re.I)),
)


def path_match(path):
    name = path.name.lower()
    parents = {part.lower() for part in path.parts[:-1]}
    benchmark_dirs = {"tpch", "tpc-h", "ssb", "ssb-queries", "clickbench"}
    if DATA_FILE.fullmatch(name):
        return "benchmark dataset filename"
    if (name == "queries.sql" and parents & benchmark_dirs) or SSB_QUERY.fullmatch(name):
        return "upstream query filename"
    if "clickbench" in parents and name == "create.sql":
        return "ClickBench table definition path"
    if "clickbench" in parents and name == "benchmark.sh":
        return "ClickBench benchmark script path"
    if path.parent.name.lower() == "q_and_a" and name == "queries.rs":
        return "tpchgen query template path"
    if path.parent.name.lower() == "q_and_a" and TPCHGEN_ANSWER.fullmatch(name):
        return "tpchgen reference output path"
    if name.startswith("clickbench") and path.suffix.lower() == ".slt":
        return "ClickBench test filename"
    if ("benchmarks" in parents or parents & {"tpch", "tpc-h"}) and TPCH_QUERY.fullmatch(name):
        return "TPC-H query path"
    in_answer_dir = "benchmarks" in parents and parents & {"answers", "results"}
    if (parents & benchmark_dirs or in_answer_dir) and ANSWER_FILE.fullmatch(name):
        return "benchmark reference output path"
    if parents & {"tpch", "tpc-h", "ssb"} and TABLE_EXPORT.fullmatch(name):
        return "benchmark dataset path"
    return None


def matching_schema(data):
    for benchmark, columns in QUERY_COLUMNS:
        if len({word.lower() for word in columns.findall(data)}) >= 2:
            return benchmark
    return None


def sql_text(data, state):
    # Keep offsets and line breaks so comments cannot join adjacent identifiers.
    sql = bytearray(data)
    offset = 0
    quote_start = None
    while offset < len(data):
        if state == b"/*":
            end = data.find(b"*/", offset)
            stop = len(data) if end == -1 else end + 2
            sql[offset:stop] = re.sub(rb"[^\n]", b" ", data[offset:stop])
            offset = stop
            if end != -1:
                state = None
        elif state is not None:
            end = None
            for token in SQL_QUOTE_END[state].finditer(data, offset):
                if token[1]:
                    end = token.end()
                    break
            stop = len(data) if end is None else end
            # Only expose a complete, simple quoted identifier to the schema matcher.
            if (state != b"'" and quote_start is not None and end is not None
                    and IDENTIFIER.fullmatch(data[quote_start + 1:end - 1])):
                sql[quote_start] = data[quote_start]
            else:
                start = offset if quote_start is None else quote_start
                sql[start:stop] = re.sub(rb"[^\n]", b" ", data[start:stop])
            offset = stop
            if end is not None:
                state = None
                quote_start = None
        else:
            marker = SQL_MARKER.search(data, offset)
            if marker is None:
                break
            offset = marker.end()
            state = marker[0]
            if state in (b"--", b"#"):
                newline = data.find(b"\n", offset)
                offset = len(data) if newline == -1 else newline
                sql[marker.start():offset] = b" " * (offset - marker.start())
                state = None
            elif state == b"/*":
                sql[marker.start():offset] = b" " * (offset - marker.start())
            else:
                quote_start = marker.start()
                # The opening quote can be the last byte of a chunk.
                sql[quote_start] = ord(" ")
    return bytes(sql), state


def text_match(data):
    for start in SQL_START.finditer(data):
        snippet = data[start.end():start.end() + 2048].split(b";", 1)[0]
        if benchmark := matching_schema(snippet):
            return f"{benchmark} query column signature"
    # TPC-H and SSB permit self-authored DDL. ClickBench DDL carries its own signature.
    for start in DDL_START.finditer(data):
        snippet = data[start.end():start.end() + 2048].split(b";", 1)[0]
        if matching_schema(snippet) == "ClickBench":
            return "ClickBench table definition column signature"
    return None


class MarkdownSql:
    def __init__(self):
        self.fence = None
        self.scan_fence = False
        self.indented = False
        # From outermost to innermost, a quote marker or a list item's content indent.
        self.containers = []
        self.paragraph = False

    def sections(self, lines):
        sections = []
        code = []

        def finish_code():
            if self.scan_fence or self.indented:
                sections.extend((b"".join(code), None))
                code.clear()
            self.fence = None
            self.scan_fence = self.indented = False

        for line in lines:
            # Resolve tab stops before stripping any prefixes so a prefix can
            # consume part of a tab and leave the remaining columns in place.
            line = line.expandtabs(4)
            for depth, container in enumerate(self.containers):
                if container is None:
                    quote = MARKDOWN_QUOTE.match(line)
                    if not quote:
                        break
                    line = line[quote.end():]
                elif line.strip(b" \t\r\n"):
                    if MARKDOWN_INDENT.match(line).end() < container:
                        break
                    line = line[container:]
            else:
                depth = len(self.containers)

            if depth < len(self.containers):
                # An unmarked paragraph continuation keeps its containers.
                content = line.rstrip(b"\r\n")
                fence = MARKDOWN_FENCE.fullmatch(content)
                item = MARKDOWN_LIST.match(line)
                if (self.paragraph and content.strip(b" \t")
                        and not (MARKDOWN_ATX.match(line) or MARKDOWN_QUOTE.match(line)
                                 or MARKDOWN_BREAK.fullmatch(content) or fence or item)):
                    continue
                del self.containers[depth:]
                finish_code()
                self.paragraph = False

            marker = MARKDOWN_FENCE.fullmatch(line.rstrip(b"\r\n"))
            if self.fence:
                if marker and marker[1].startswith(self.fence) and not marker[2].strip():
                    finish_code()
                elif self.scan_fence:
                    code.append(line)
                continue

            if self.indented:
                if not line.strip(b" \t\r\n"):
                    code.append(b"\n")
                    continue
                if MARKDOWN_INDENT.match(line).end() >= 4:
                    code.append(line[4:])
                    continue
                finish_code()

            # Consume new containers in the order they appear before classifying the block.
            while True:
                content = line.rstrip(b"\r\n")
                if MARKDOWN_BREAK.fullmatch(content):
                    break
                if quote := MARKDOWN_QUOTE.match(line):
                    self.containers.append(None)
                    line = line[quote.end():]
                    self.paragraph = False
                    continue
                item = MARKDOWN_LIST.match(line)
                if not item or (self.paragraph and MARKDOWN_SETEXT.fullmatch(content)):
                    break
                token = item[1]
                remainder = line[item.end():]
                body = remainder.lstrip(b" ")
                has_body = bool(body.rstrip(b"\r\n"))
                if self.paragraph and (not has_body or (len(token) > 1 and token[:-1] != b"1")):
                    break
                start = item.end()
                width = len(remainder) - len(body) if has_body else 1
                # Five or more padding columns leave indented code in the item.
                padding_width = 1 if width > 4 else width
                self.containers.append(start + padding_width)
                line = b" " * (width - padding_width) + body
                self.paragraph = False

            if not content.strip(b" \t"):
                self.paragraph = False
            elif MARKDOWN_INDENT.match(line).end() >= 4 and not self.paragraph:
                self.indented = True
                code.append(line[4:])
            elif marker := MARKDOWN_FENCE.fullmatch(content):
                delimiter, info = marker.groups()
                info = info.strip()
                if delimiter.startswith(b"`") and b"`" in info:
                    self.paragraph = True
                else:
                    self.fence = delimiter
                    self.scan_fence = not info or info.lower().split(None, 1)[0] in SQL_FENCE_LANGUAGES
                    self.paragraph = False
            else:
                self.paragraph = not (
                    MARKDOWN_ATX.match(line)
                    or MARKDOWN_BREAK.fullmatch(content)
                    or (self.paragraph and MARKDOWN_SETEXT.fullmatch(content))
                )

        if code:
            sections.append(b"".join(code))
        return sections


def content_match(stream, path):
    digest = hashlib.sha256() if UPSTREAM_SHA256 else None
    tail = b""
    state = None
    markdown = MarkdownSql() if path.suffix.lower() in {".md", ".markdown"} else None
    first_chunk = True
    # Read whole lines so comment delimiters and quoted escapes stay intact.
    while lines := stream.readlines(1024 * 1024):
        chunk = b"".join(lines)
        if first_chunk and (header := DATA_HEADER.match(chunk)):
            if benchmark := matching_schema(header[0]):
                return f"{benchmark} dataset header"
        if digest is not None:
            digest.update(chunk)
        first_chunk = False
        if TPC_LICENSE.search(chunk):
            return "TPC license header"
        sections = (chunk,)
        if markdown:
            sections = markdown.sections(lines)
        for section in sections:
            if section is None:
                tail, state = b"", None
                continue
            sql, state = sql_text(section, state)
            data = tail + sql
            if hit := text_match(data):
                return hit
            # Keep enough context to match a query signature across chunk boundaries.
            tail = data[-4096:]
            if len(data) > 4096:
                preceding = data[-4097:-4096]
                # Preserve statement boundaries without treating a cut mid-line as a new line.
                tail = (preceding if preceding in (b"\n", b";") else b"\0") + tail
    if digest is not None and (artifact := UPSTREAM_SHA256.get(digest.hexdigest())):
        return f"upstream SHA-256 ({artifact})"
    return None


def self_test():
    ordinary_sql = "SELECT 1;\n"
    synthetic_query = "SELECT watchid, isrefresh FROM local_probe;\n"
    synthetic_ddl = "CREATE TABLE local_probe (watchid INT, isrefresh INT);\n"
    cases = (
        ("tpchgen-answer-sf1", "vendor/tpchgen-4.0.0/src/q_and_a/answers_sf1.rs",
         "// synthetic placeholder\n", None, "tpchgen reference output path"),
        ("tpchgen-answer-sibling", "q_and_a/answers_sf10.rs",
         "// synthetic placeholder\n", None, "tpchgen reference output path"),
        ("tpchgen-query-path", "vendor/tpchgen/src/q_and_a/queries.rs",
         "// synthetic placeholder\n", None, "tpchgen query template path"),
        ("clickbench-create-path", "vendor/ClickBench/doris/create.sql",
         "CREATE TABLE local_probe (id INT);\n", None, "ClickBench table definition path"),
        ("clickbench-queries-path", "benchmarks/clickbench/queries.sql",
         ordinary_sql, None, "upstream query filename"),
        ("clickbench-benchmark-path", "vendor/ClickBench/doris/benchmark.sh",
         "# synthetic placeholder\n", None, "ClickBench benchmark script path"),
        ("ordinary-queries", "tests/sql/queries.sql", ordinary_sql, None, None),
        ("query-columns-across-statements", "tests/sql/queries.sql",
         "SELECT watchid; SELECT isrefresh;\n", None, None),
        ("query-columns-in-line-comment", "tests/sql/queries.sql",
         ordinary_sql + "-- watchid, isrefresh\n", None, None),
        ("query-columns-in-inline-comment", "tests/sql/queries.sql",
         "SELECT watchid -- isrefresh\n;\n", None, None),
        ("query-columns-in-block-comment", "tests/sql/queries.sql",
         "SELECT watchid /*\nisrefresh\n*/;\n", None, None),
        ("ddl-columns-across-statements", "tests/sql/schema.sql",
         "CREATE TABLE local_probe (watchid INT); CREATE TABLE other_probe (isrefresh INT);\n",
         None, None),
        ("ddl-columns-in-comments", "tests/sql/schema.sql",
         "CREATE TABLE local_probe (\n  id INT -- watchid\n  /* isrefresh */\n);\n",
         None, None),
        ("query-delimiters-in-quotes-and-comments", "tests/sql/queries.sql",
         "SELECT 'synthetic; --', `watchid`, /* ; */ `isrefresh`;\n",
         None, "ClickBench query column signature"),
        ("query-columns-in-double-quoted-alias", "tests/sql/queries.sql",
         'SELECT 1 AS "watchid isrefresh";\n', None, None),
        ("query-columns-in-backtick-alias", "tests/sql/queries.sql",
         "SELECT 1 AS `watchid isrefresh`;\n", None, None),
        ("query-columns-separately-double-quoted", "tests/sql/queries.sql",
         'SELECT "watchid", "isrefresh";\n', None, "ClickBench query column signature"),
        ("markdown-sql-after-apostrophe", "docs/design/probe.md",
         "Ferrolap's notes.\n\n```sql\nSELECT watchid, isrefresh;\n```\n",
         None, "ClickBench query column signature"),
        ("markdown-prose-and-non-sql-fence", "docs/design/probe.md",
         "Select watchid and isrefresh in the editor.\n\n"
         "```text\nSelect watchid and isrefresh in the editor.\n```\n"
         "~~~sql\nSELECT 1;\n~~~\n",
         None, None),
        ("markdown-four-space-sql", "docs/design/probe.md",
         "    " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-tab-indented-sql", "docs/design/probe.md",
         "Notes.\n\n\tSELECT watchid,\n\t\n\tisrefresh FROM local_probe;\n",
         None, "ClickBench query column signature"),
        ("markdown-quoted-sql-fence", "docs/design/probe.md",
         "> ```sql\n> " + synthetic_query + "> ```\n",
         None, "ClickBench query column signature"),
        ("markdown-nested-quoted-unlabeled-fence", "docs/design/probe.md",
         ">> ~~~\n> > " + synthetic_query + ">> ~~~\n",
         None, "ClickBench query column signature"),
        ("markdown-quoted-text-fence", "docs/design/probe.md",
         "> ````text\n>     " + synthetic_query + "> ````\n", None, None),
        ("markdown-paragraph-and-list-continuation", "docs/design/probe.md",
         "Notes.\n    " + synthetic_query + "\n- Notes.\n  " + synthetic_query,
         None, None),
        ("markdown-ordered-list-continuation-after-blank", "docs/design/probe.md",
         "10. Notes.\n\n    Select watchid and isrefresh in the editor.\n", None, None),
        ("markdown-ordered-list-indented-sql", "docs/design/probe.md",
         "10. Notes.\n\n        " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-atx-heading-before-indented-sql", "docs/design/probe.md",
         "# Notes\n    " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-setext-dash-before-indented-sql", "docs/design/probe.md",
         "Notes\n-----\n    " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-setext-equals-in-quote-list-before-indented-sql", "docs/design/probe.md",
         "> - Notes\n>   ====\n>       " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-equals-without-paragraph", "docs/design/probe.md",
         "====\n    " + synthetic_query, None, None),
        ("markdown-indented-dashes-within-paragraph", "docs/design/probe.md",
         "Notes\n    -----\n    " + synthetic_query, None, None),
        ("markdown-thematic-break-before-indented-sql", "docs/design/probe.md",
         "- - -\n    " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-ordered-list-quote-indented-sql", "docs/design/probe.md",
         "10. Notes.\n\n    > # Notes\n    >     " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-tab-after-new-list-quote", "docs/design/probe.md",
         "10. >\t-     " + synthetic_query, None, "ClickBench query column signature"),
        ("markdown-tab-after-continuing-list-quote", "docs/design/probe.md",
         "10. >\t# Notes\n\t>\t-     " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-tabbed-list-paragraph-continuation", "docs/design/probe.md",
         "10. >\t- Notes\n\t>\t  " + synthetic_query, None, None),
        ("markdown-tabbed-quote-text-fence", "docs/design/probe.md",
         "10. >\t```text\n\t>     " + synthetic_query + "\t>\t```\n", None, None),
        ("markdown-ordered-list-quote-text-fence", "docs/design/probe.md",
         "10. > ```text\n    >     " + synthetic_query + "    > ```\n",
         None, None),
        ("markdown-list-quote-end-resets-comment", "docs/design/probe.md",
         "10. > # Notes\n    >     SELECT /* unfinished\n    # Notes\n        " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-atx-marker-without-space", "docs/design/probe.md",
         "#Notes\n    " + synthetic_query, None, None),
        ("markdown-list-end-resets-comment", "docs/design/probe.md",
         "10. Notes.\n\n        SELECT /* unfinished\n# Notes\n    " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-indent-to-fence-resets-quote", "docs/design/probe.md",
         "    SELECT 'unfinished\n```sql\n" + synthetic_query + "```\n",
         None, "ClickBench query column signature"),
        ("markdown-fence-to-indent-resets-comment", "docs/design/probe.md",
         "```sql\nSELECT /* unfinished\n```\n\n    " + synthetic_query,
         None, "ClickBench query column signature"),
        ("markdown-quote-end-resets-fence", "docs/design/probe.md",
         "> ```sql\n> SELECT 'unfinished\n```sql\n" + synthetic_query + "```\n",
         None, "ClickBench query column signature"),
        ("markdown-sql-fences-have-independent-state", "docs/design/probe.md",
         "```sql\nSELECT 'unfinished\n```\n\n"
         "~~~~SQL\nSELECT watchid, isrefresh;\n~~~~\n",
         None, "ClickBench query column signature"),
        ("markdown-query-columns-across-fences", "docs/design/probe.md",
         "```sql\nSELECT watchid\n```\n\n```\nisrefresh\n```\n", None, None),
        ("staged-ddl-signature", "tests/sql/schema.sql",
         synthetic_ddl, ordinary_sql, "ClickBench table definition column signature"),
        ("worktree-query-signature", "tests/sql/queries.sql",
         ordinary_sql, synthetic_query,
         "ClickBench query column signature"),
        ("generated-exclusion", "tests/generated/clickbench/create.sql",
         synthetic_ddl, None, None),
        ("ignored-exclusion", "ignored/clickbench/create.sql", synthetic_ddl, None, None),
        ("cache-exclusion", "cache/clickbench/create.sql", synthetic_ddl, None, None),
    )
    with tempfile.TemporaryDirectory(prefix="ferrolap-license-") as temp:
        for name, path, staged, edited, reason in cases:
            repo = Path(temp) / name
            (repo / "scripts").mkdir(parents=True)
            script = repo / "scripts/check-license.sh"
            shutil.copyfile("scripts/check-license.sh", script)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            (repo / ".gitignore").write_text("/ignored/\n", encoding="utf-8")
            fixture = repo / path
            fixture.parent.mkdir(parents=True)
            fixture.write_text(staged, encoding="utf-8")
            subprocess.run(["git", "add", "-f", "--", path, "scripts/check-license.sh"],
                           cwd=repo, check=True)
            if edited is not None:
                fixture.write_text(edited, encoding="utf-8")
            result = subprocess.run(
                ["bash", str(script)], cwd=repo, capture_output=True, text=True,
                env={**os.environ, "FERROLAP_BENCH_CACHE": "cache"},
            )
            expected = int(reason is not None)
            if result.returncode != expected or (reason and f"{path!r}: {reason}" not in result.stderr):
                sys.exit(f"{name}: expected status {expected} ({reason}), got "
                         f"{result.returncode}\n{result.stdout}{result.stderr}")
            print(f"{name}: passed")


def index_match(oid, path):
    with subprocess.Popen(["git", "cat-file", "blob", oid], stdout=subprocess.PIPE) as blob:
        hit = content_match(blob.stdout, path)
        if hit:
            return hit
        if blob.wait():
            raise subprocess.CalledProcessError(blob.returncode, blob.args)
    return None


def git(*args):
    return subprocess.check_output(["git", *args])


if sys.argv[1:] == ["--self-test"]:
    self_test()
    sys.exit(0)
if sys.argv[1:]:
    sys.exit("usage: scripts/check-license.sh [--self-test]")


cache = Path(os.environ.get("FERROLAP_BENCH_CACHE") or "~/.cache/ferrolap-bench").expanduser()
root = Path.cwd()
cache_paths = {
    path for path in {Path(os.path.abspath(cache)), cache.resolve()}
    if path != root and path.is_relative_to(root)
}
ignored = set(git("ls-files", "-z", "--cached", "--ignored", "--exclude-standard").split(b"\0"))
entries = git("ls-files", "-z", "--stage").split(b"\0")
errors = []
for entry in filter(None, entries):
    fields, raw_path = entry.split(b"\t", 1)
    mode, oid, stage = fields.decode("ascii").split()
    path = PurePosixPath(os.fsdecode(raw_path))
    if raw_path in ignored or path.parts[0] == "target" or path.parts[:2] == ("tests", "generated"):
        continue
    worktree_path = root / path
    if any(worktree_path.is_relative_to(cache) for cache in cache_paths):
        continue
    if mode == "160000":  # A submodule entry records a commit rather than file bytes.
        continue
    hit = path_match(path)
    if not hit:
        hit = index_match(oid, path)
    if not hit and stage == "0" and mode.startswith("100"):
        # Also check local edits to tracked regular files without following symlinks.
        try:
            if stat.S_ISREG(worktree_path.lstat().st_mode) and worktree_path == worktree_path.resolve():
                with worktree_path.open("rb") as stream:
                    hit = content_match(stream, path)
        except FileNotFoundError:
            pass
    if hit:
        errors.append(f"{str(path)!r}: {hit}")

if errors:
    print("benchmark license check failed:", file=sys.stderr)
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("benchmark license check passed")
PY
