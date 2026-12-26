from pathlib import Path
import sys


def is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def scan_file(path: Path) -> list[tuple[int, str]]:
    text = path.read_text(encoding="utf-8")
    lines = text.splitlines()
    violations: list[tuple[int, str]] = []

    i = 0
    n = len(text)
    line = 1

    while i < n:
        ch = text[i]

        if ch == "\n":
            line += 1
            i += 1
            continue

        if ch == "r" and (i == 0 or not is_ident_char(text[i - 1]) or (text[i - 1] == "b" and (i < 2 or not is_ident_char(text[i - 2])))):
            j = i + 1
            hashes = 0
            while j < n and text[j] == "#":
                hashes += 1
                j += 1
            if j < n and text[j] == '"':
                closing = '"' + "#" * hashes
                i = j + 1
                while i < n:
                    if text[i] == "\n":
                        line += 1
                    if text.startswith(closing, i):
                        i += len(closing)
                        break
                    i += 1
                continue

        if ch == '"':
            i += 1
            while i < n:
                if text[i] == "\n":
                    line += 1
                elif text[i] == "\\":
                    if i + 1 < n and text[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                elif text[i] == '"':
                    i += 1
                    break
                i += 1
            continue

        if ch == "'":
            if i + 1 < n and text[i + 1] == "\\":
                j = i + 2
                while j < n and text[j] != "'" and text[j] != "\n":
                    j += 1
                if j < n and text[j] == "'":
                    i = j + 1
                    continue
            elif i + 2 < n and text[i + 1] != "'" and text[i + 1] != "\n" and text[i + 2] == "'":
                i += 3
                continue
            i += 1
            continue

        if ch == "/" and i + 1 < n:
            nxt = text[i + 1]
            if nxt == "/":
                third = text[i + 2] if i + 2 < n else ""
                fourth = text[i + 3] if i + 3 < n else ""
                is_doc = (third == "!") or (third == "/" and fourth != "/")
                if not is_doc:
                    content = lines[line - 1].strip() if 0 <= line - 1 < len(lines) else ""
                    violations.append((line, content))
                while i < n and text[i] != "\n":
                    i += 1
                continue
            if nxt == "*":
                content = lines[line - 1].strip() if 0 <= line - 1 < len(lines) else ""
                violations.append((line, content))
                i += 2
                depth = 1
                while i < n and depth > 0:
                    if text[i] == "\n":
                        line += 1
                        i += 1
                    elif text.startswith("/*", i):
                        depth += 1
                        i += 2
                    elif text.startswith("*/", i):
                        depth -= 1
                        i += 2
                    else:
                        i += 1
                continue

        i += 1

    return violations


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    files = sorted((root / "backend" / "crates").glob("*/src/**/*.rs"))
    found = False

    for path in files:
        rel = path.relative_to(root)
        for line_no, content in scan_file(path):
            print(f"{rel}:{line_no}: {content}")
            found = True

    if found:
        print(
            "\nError: non-doc comments are disallowed in backend/crates/*/src/. "
            "Express intent through types, naming, or a lint rule instead of inline comments."
        )
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
