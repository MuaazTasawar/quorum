#!/usr/bin/env python3
"""Checks that every link between the documents, and from them to files and headings, leads somewhere.

    python3 scripts/check_links.py

Links to other sites are not followed.
"""
import pathlib
import re
import sys

# [text](link), and the pictures written as HTML.
LINK = r"\]\(([^)\s]+)\)|(?:src|href)=\"([^\"]+)\""
ROOT = pathlib.Path(__file__).resolve().parent.parent


def lines(path):
    """The lines outside code blocks."""
    code = False
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.lstrip().startswith("```"):
            code = not code
        elif not code:
            yield number, line


def anchors(path):
    """What GitHub calls the headings of a page."""
    found = set()
    for _, line in lines(path):
        if re.match(r"#{1,6} ", line):
            text = re.sub(r"\[([^]]*)\]\([^)]*\)", r"\1", line.lstrip("#").strip().lower())
            name = re.sub(r"[^\w\- ]", "", text).replace(" ", "-")
            number = 0
            while (name if not number else f"{name}-{number}") in found:
                number += 1
            found.add(name if not number else f"{name}-{number}")
    return found


def main():
    pages = [ROOT / "README.md", ROOT / "CHANGELOG.md", *sorted((ROOT / "docs").glob("*.md"))]
    wrong = []
    links = 0
    for page in pages:
        for number, line in lines(page):
            for link in re.findall(LINK, re.sub(r"`[^`]*`", "", line)):
                link = "".join(link)
                if re.match(r"[a-z]+:", link):
                    continue
                links += 1
                file, _, heading = link.partition("#")
                target = (page.parent / file).resolve() if file else page
                if not target.exists():
                    wrong.append(f"{page.relative_to(ROOT)}:{number}: no such file: {link}")
                elif heading and heading not in anchors(target):
                    wrong.append(f"{page.relative_to(ROOT)}:{number}: no such heading: {link}")
    print("\n".join(wrong) or f"{links} links on {len(pages)} pages lead somewhere")
    sys.exit(bool(wrong))


if __name__ == "__main__":
    main()
