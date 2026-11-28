#!/usr/bin/env python3
"""Generate and check Markdown excerpts from named source regions."""

import argparse
import os
from pathlib import Path
import re
import sys
from urllib.parse import quote, unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
OPEN = re.compile(r"<!-- snippet: ([^#\n]+)#([\w-]+) -->")
CLOSE = "<!-- /snippet -->"
REGION = re.compile(r"\s*(?://|#)\s+region ([\w-]+)\s*")
END = re.compile(r"\s*(?://|#)\s+endregion\s*")
FENCE = re.compile(r" {0,3}(\x60{3,}|~{3,})(.*)")
DESTINATION = r"""(?:<([^>]+)>|([^\s)]+))(?:\s+["'][^"']*["'])?"""
LINK = re.compile(r"\[[^\]\n]*\]\(" + DESTINATION + r"\)")
REFERENCE = re.compile(r" {0,3}\[[^\]]+\]:\s*" + DESTINATION + r"\s*$")
LANGUAGES = {".java": "java", ".py": "python", ".sh": "sh", ".yaml": "yaml", ".xml": "xml"}


def find_region(source, name):
    lines = source.read_text(encoding="utf-8").splitlines()
    regions = {}
    opened = None
    for index, line in enumerate(lines):
        match = REGION.fullmatch(line)
        if match:
            if opened or match[1] in regions:
                raise ValueError(f"{source}: nested or duplicate region {match[1]}")
            opened = (match[1], index + 1)
        elif END.fullmatch(line):
            if not opened or opened[1] == index:
                raise ValueError(f"{source}: unmatched endregion or empty region")
            regions[opened[0]] = (opened[1], index)
            opened = None
    if opened:
        raise ValueError(f"{source}: unclosed region {opened[0]}")
    if name not in regions:
        raise ValueError(f"{source}: region {name!r} missing")
    first, after = regions[name]
    return first + 1, after, lines[first:after]


def excerpt(root, doc, path, name):
    source = (root / path).resolve()
    if Path(path).is_absolute() or not source.is_relative_to(root) or not source.is_file():
        raise ValueError(f"missing or invalid repository source: {path}")
    first, last, lines = find_region(source, name)
    relative = quote(Path(os.path.relpath(source, doc.parent)).as_posix())
    code = "\n".join(lines)
    fence = "\x60" * max(3, 1 + max((len(run) for run in re.findall(r"\x60+", code)), default=0))
    return [
        "",
        f"[Open {source.name} on GitHub (lines {first}-{last})]({relative}#L{first}-L{last})",
        "",
        fence + LANGUAGES.get(source.suffix, ""),
        *lines,
        fence,
        "",
    ]


def render(root, doc, original):
    lines = original.splitlines()
    output = []
    index = 0
    while index < len(lines):
        line = lines[index]
        match = OPEN.fullmatch(line)
        output.append(line)
        index += 1
        if match:
            output.extend(excerpt(root, doc, *match.groups()))
            while index < len(lines) and lines[index] != CLOSE:
                if lines[index].startswith("<!-- snippet:"):
                    raise ValueError("nested snippet marker or missing closing marker")
                index += 1
            if index == len(lines):
                raise ValueError("missing closing snippet marker")
            output.append(CLOSE)
            index += 1
        elif line.lstrip().startswith(("<!-- snippet:", "<!-- /snippet")):
            raise ValueError("malformed or unmatched snippet marker")
    return "\n".join(output) + ("\n" if original.endswith("\n") else "")


def check_links(root, doc, markdown):
    fence = None
    for index, line in enumerate(markdown.splitlines(), 1):
        marker = FENCE.fullmatch(line)
        if fence:
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence) and not marker[2].strip():
                fence = None
            continue
        if marker:
            fence = marker[1]
            continue
        line = re.sub(r"(\x60+).*?\1", "", line)
        links = list(LINK.finditer(line))
        reference = REFERENCE.fullmatch(line)
        if reference:
            links.append(reference)
        for match in links:
            destination = match[1] or match[2]
            url = urlsplit(destination)
            if url.scheme or url.netloc or url.path.startswith("/"):
                raise ValueError(f"line {index}: expected a relative link: {destination}")
            target = (doc.parent / unquote(url.path)).resolve() if url.path else doc
            if not target.is_relative_to(root) or not target.exists():
                raise ValueError(f"line {index}: missing link target: {destination}")
            if re.match(r"L\d", url.fragment):
                line_range = re.fullmatch(r"L([1-9]\d*)(?:-L([1-9]\d*))?", url.fragment)
                if not line_range or not target.is_file():
                    raise ValueError(f"line {index}: invalid source line range: {destination}")
                first = int(line_range[1])
                last = int(line_range[2] or first)
                line_count = len(target.read_text(encoding="utf-8").splitlines())
                if not first <= last <= line_count:
                    raise ValueError(f"line {index}: invalid source line range: {destination}")


def process(root, check=False):
    errors = []
    for doc in sorted(root.rglob("*.md")):
        if {".git", "target"}.intersection(doc.relative_to(root).parts):
            continue
        try:
            original = doc.read_text(encoding="utf-8")
            updated = render(root, doc, original)
            if check and original != updated:
                errors.append(f"{doc.relative_to(root)}: stale snippet or line range; run python3 scripts/snippets.py")
            check_links(root, doc, original if check else updated)
            if not check and original != updated:
                doc.write_text(updated, encoding="utf-8")
        except (OSError, ValueError) as failure:
            errors.append(f"{doc.relative_to(root)}: {failure}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail instead of rewriting stale snippets")
    args = parser.parse_args()
    errors = process(ROOT, args.check)
    for error in errors:
        print(error, file=sys.stderr)
    if not errors:
        print("Snippet and relative link check passed." if args.check else "Snippets updated.")
    return bool(errors)


if __name__ == "__main__":
    sys.exit(main())
