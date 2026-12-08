#!/usr/bin/env python3
"""Repository checks for agent-facing prose.

Enforces the rules that used to live as prose in AGENTS.md and
.github/copilot-instructions.md:

1. One language everywhere: English only in docs and source comments.
   Non-English text is only allowed in string literals that are test data.
2. No language-policy statements. Rules like "comment in Chinese" created the
   mixed-language state this check exists to prevent.
3. Every markdown link resolves, docs are one hop from the README, and every
   docs page links back to it.
4. Cargo.toml stays at the CI-managed placeholder version.
5. Agent docs do not hardcode test counts (CI reports the real number).

Run from the repository root:

    python3 scripts/check_docs.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SKIP_DIRS = {"target", ".git", ".pi"}
DOC_SUFFIXES = {".md"}
CODE_SUFFIXES = {".rs", ".toml", ".yml", ".yaml"}
AGENT_DOCS = ("AGENTS.md", "README.md", ".github/copilot-instructions.md")

CJK = re.compile(r"[\u3000-\u303f\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uff00-\uffef]")
# Directives that tell a writer which language to use. English-only is enforced
# by the CJK check, so any directive here is redundant or contradictory.
LANGUAGE_POLICY = re.compile(
    r"(中文回复|使用中文|中文注释|中文文档|英文回复|用英语|"
    r"respond in (chinese|english|中文)|reply in (chinese|english)|"
    r"answer in (chinese|english)|comments? in (chinese|english)|"
    r"docs? in (chinese|english)|write in (chinese|english))",
    re.IGNORECASE,
)
TEST_COUNT_CLAIM = re.compile(r"\b\d+\s+(?:unit\s+)?tests?\b", re.IGNORECASE)
MARKDOWN_LINK = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")

failures: list[str] = []
checked = 0


def fail(path: Path, line: int, message: str) -> None:
    rel = path.relative_to(ROOT)
    failures.append(f"{rel}:{line}: {message}")


def source_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or SKIP_DIRS.intersection(path.parts):
            continue
        if path.suffix in DOC_SUFFIXES | CODE_SUFFIXES:
            files.append(path)
    return files


def strip_rust_strings(line: str) -> str:
    """Drop string/char literal contents so test data is not flagged."""
    out = []
    i = 0
    quote = None
    while i < len(line):
        ch = line[i]
        if quote:
            if ch == "\\":
                i += 2
                continue
            if ch == quote:
                quote = None
            out.append(" ")
        elif ch in "\"'":
            quote = ch
            out.append(" ")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def check_rust(path: Path) -> None:
    """Check comments only: doc comments, line comments, block comments."""
    text = path.read_text(encoding="utf-8", errors="replace")
    in_block = False
    for number, raw in enumerate(text.splitlines(), 1):
        if in_block:
            if "*/" in raw:
                in_block = False
            check_text(path, number, raw, where="comment")
            continue
        stripped = raw.lstrip()
        if stripped.startswith("//"):
            check_text(path, number, raw, where="comment")
            continue
        code = strip_rust_strings(raw)
        if "/*" in code:
            in_block = "*/" not in code.split("/*", 1)[1]
            check_text(path, number, raw, where="comment")
            continue
        if "//" in code:
            check_text(path, number, code.split("//", 1)[1], where="comment")


def check_text(path: Path, line: int, text: str, where: str) -> None:
    global checked
    checked += 1
    if CJK.search(text):
        fail(path, line, f"non-English text in {where}: {text.strip()[:120]}")
    policy = LANGUAGE_POLICY.search(text)
    if policy and is_agent_doc(path):
        fail(path, line, f"language policy statement: {policy.group(0)!r}")


def is_agent_doc(path: Path) -> bool:
    return path.relative_to(ROOT).as_posix() in AGENT_DOCS


def check_markdown(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    for number, line in enumerate(text.splitlines(), 1):
        check_text(path, number, line, where="markdown")
        if is_agent_doc(path):
            claim = TEST_COUNT_CLAIM.search(line)
            if claim:
                fail(path, number, f"hardcoded test count {claim.group(0)!r}")
    check_links(path, text)


def check_links(path: Path, text: str) -> None:
    for number, line in enumerate(text.splitlines(), 1):
        for target in MARKDOWN_LINK.findall(line):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                if "github.com/Dr1mH4X/tsclient-rs/blob/" in target:
                    fail(path, number, f"absolute repo link, use a relative path: {target}")
                continue
            resolved = (path.parent / target.split("#", 1)[0]).resolve()
            if not resolved.exists():
                fail(path, number, f"broken link: {target}")


def check_readme_graph() -> None:
    readme = ROOT / "README.md"
    if not readme.exists():
        failures.append("README.md is missing")
        return
    readme_links = link_targets(readme)
    for doc in sorted((ROOT / "docs").glob("*.md")):
        rel = doc.relative_to(ROOT).as_posix()
        if rel not in readme_links:
            failures.append(f"README.md: docs page not linked directly: {rel}")
        back = link_targets(doc)
        if "README.md" not in back:
            failures.append(f"{rel}: missing back-link to ../README.md")


def link_targets(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    out = set()
    for target in MARKDOWN_LINK.findall(text):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        out.add((path.parent / target.split("#", 1)[0]).resolve().relative_to(ROOT).as_posix())
    return out


def check_dead_code_doc() -> None:
    """docs/dead-code.md must list exactly the files that suppress dead code."""
    allowed = re.compile(r"#\[allow\((?:dead_code|unused_imports)\)\]")
    suppressed = {
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "src").rglob("*.rs")
        if allowed.search(path.read_text(encoding="utf-8"))
    }
    doc = ROOT / "docs" / "dead-code.md"
    if not doc.exists():
        failures.append("docs/dead-code.md is missing")
        return
    documented = set(re.findall(r"`(src/[^`]+\.rs)`", doc.read_text(encoding="utf-8")))
    for path in sorted(suppressed - documented):
        failures.append(f"docs/dead-code.md: missing row for {path}")
    for path in sorted(documented - suppressed):
        failures.append(f"docs/dead-code.md: {path} has no dead-code allow")


def check_version() -> None:
    cargo = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    match = re.search(r'(?m)^version = "([^"]+)"', cargo)
    if not match:
        failures.append("Cargo.toml: version field not found")
    elif match.group(1) != "0.0.0":
        failures.append(
            f"Cargo.toml: version is {match.group(1)!r}, must stay 0.0.0 (CI rewrites it from the tag)"
        )


def main() -> int:
    for path in source_files():
        if path.suffix == ".md":
            check_markdown(path)
        elif path.suffix == ".rs":
            check_rust(path)
        else:
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                check_text(path, number, line, where=path.suffix.lstrip("."))
    check_readme_graph()
    check_dead_code_doc()
    check_version()

    if failures:
        print("\n".join(failures))
        print(f"\n{len(failures)} failure(s)")
        return 1
    print(f"ok: {checked} lines checked, English-only, links and versions valid")
    return 0


if __name__ == "__main__":
    sys.exit(main())
