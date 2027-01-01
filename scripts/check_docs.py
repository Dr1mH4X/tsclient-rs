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
6. Dependency version snippets in README.md and docs match the latest
   docs/release/vX.Y.Z.md.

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
AGENT_DOCS = ("AGENTS.md", "README.md")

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
ALLOW_ATTR = re.compile(r"#\[allow\(([^]]+)\)\]", re.DOTALL)
REASON_ARG = re.compile(r'\breason\s*=\s*"([^"]+)"')
REPO_PATH = re.compile(r"`((?:src|examples|scripts|\.github)/[^`\s]+)`")
ERROR_CODE_REF = re.compile(r"\bErrorCode::([A-Z][A-Za-z0-9]+)\b")
CLIENT_METHOD_REF = re.compile(r"\bclient\.([a-z_][a-z0-9_]*)\(")
FENCED_CODE = re.compile(r"```.*?```", re.DOTALL)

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


def is_release_note(path: Path) -> bool:
    rel = path.relative_to(ROOT).as_posix()
    return rel.startswith("docs/release/")


def check_markdown(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    if not is_release_note(path):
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


def check_dead_code_allows() -> None:
    """Every dead_code / unused_imports allow must state its reason inline."""
    for path in sorted((ROOT / "src").rglob("*.rs")):
        text = path.read_text(encoding="utf-8")
        for match in ALLOW_ATTR.finditer(text):
            body = match.group(1)
            if "dead_code" not in body and "unused_imports" not in body:
                continue
            reason = REASON_ARG.search(body)
            if not reason or not reason.group(1).strip():
                line = text[: match.start()].count("\n") + 1
                fail(path, line, "dead_code/unused_imports allow requires reason = \"...\"")


def check_doc_references(error_codes: set[str], client_methods: set[str]) -> None:
    """Verify repo paths, ErrorCode variants, and client methods named in docs."""
    for path in sorted(ROOT.rglob("*.md")):
        if SKIP_DIRS.intersection(path.parts) or is_release_note(path):
            continue
        text = path.read_text(encoding="utf-8")
        for match in REPO_PATH.finditer(text):
            rel = match.group(1).split("#", 1)[0]
            if "*" in rel:
                continue
            if not (ROOT / rel).exists():
                line = text[: match.start()].count("\n") + 1
                fail(path, line, f"missing repo path: {rel}")
        for match in ERROR_CODE_REF.finditer(text):
            variant = match.group(1)
            if variant not in error_codes:
                line = text[: match.start()].count("\n") + 1
                fail(path, line, f"unknown ErrorCode::{variant}")
        prose = FENCED_CODE.sub(lambda m: "\n" * m.group(0).count("\n"), text)
        for match in CLIENT_METHOD_REF.finditer(prose):
            method = match.group(1)
            if method not in client_methods:
                line = prose[: match.start()].count("\n") + 1
                fail(path, line, f"unknown client method: client.{method}()")


def load_error_codes() -> set[str]:
    codes: set[str] = set()
    for rel in ("src/core/errorcode.rs", "src/core/errors.rs"):
        path = ROOT / rel
        if path.exists():
            text = path.read_text(encoding="utf-8")
            codes.update(
                re.findall(r"(?m)^\s*([A-Z][A-Za-z0-9]+)\s*=\s*(?:0x[0-9a-fA-F]+|\d+)", text)
            )
    return codes


def load_client_methods() -> set[str]:
    methods: set[str] = set()
    for path in (ROOT / "src" / "client").glob("*.rs"):
        text = path.read_text(encoding="utf-8")
        methods.update(re.findall(r"pub (?:async )?fn ([a-z_][a-z0-9_]*)\b", text))
    return methods


def check_publish_version_anchors() -> None:
    """Release workflow sed substitutions must keep matching their target files."""
    targets = (
        ("Cargo.toml", r'(?m)^version = "[^"]*"'),
        ("README.md", r'(?m)^tsclient-rs = "[^"]*"'),
        ("docs/stream.md", r'(?m)^version = "[^"]*"'),
        ("docs/open-protocol.md", r'tsclient-rs = \{ version = "[^"]*"'),
    )
    for rel, pattern in targets:
        path = ROOT / rel
        if not path.exists():
            failures.append(f"publish.yml target missing: {rel}")
            continue
        if not re.search(pattern, path.read_text(encoding="utf-8")):
            failures.append(f"{rel}: publish.yml version pattern {pattern!r} matched nothing")


def check_doc_dependency_versions() -> None:
    """Dependency snippets must agree with each other and the latest release notes."""
    snippets = (
        ("README.md", r'(?m)^tsclient-rs = "([^"]*)"'),
        ("docs/stream.md", r'(?m)^version = "([^"]*)"'),
        ("docs/open-protocol.md", r'tsclient-rs = \{ version = "([^"]*)"'),
    )
    found: dict[str, str] = {}
    for rel, pattern in snippets:
        path = ROOT / rel
        if not path.exists():
            failures.append(f"dependency version snippet missing: {rel}")
            continue
        match = re.search(pattern, path.read_text(encoding="utf-8"))
        if not match:
            failures.append(f"{rel}: dependency version snippet not found")
            continue
        found[rel] = match.group(1)
    if not found:
        return
    releases = [
        p.stem[1:]
        for p in (ROOT / "docs" / "release").glob("v*.md")
        if re.fullmatch(r"v\d+\.\d+\.\d+", p.stem)
    ]
    if not releases:
        failures.append("docs/release: no vX.Y.Z.md release notes found")
        return
    latest = max(releases, key=lambda v: tuple(int(part) for part in v.split(".")))
    for rel, version in sorted(found.items()):
        if version != latest:
            failures.append(
                f"{rel}: dependency version {version!r}, latest release is {latest!r}"
            )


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
    check_dead_code_allows()
    check_doc_references(load_error_codes(), load_client_methods())
    check_publish_version_anchors()
    check_doc_dependency_versions()
    check_version()

    if failures:
        print("\n".join(failures))
        print(f"\n{len(failures)} failure(s)")
        return 1
    print(f"ok: {checked} lines checked, English-only, links, refs, allows, and versions valid")
    return 0


if __name__ == "__main__":
    sys.exit(main())
