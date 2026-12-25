"""Follow docs/quickstart.md exactly as it is written, in an empty directory.

Files that the text asks to save are written, ``bash`` blocks are run in order, and each ``text`` block must be the
output of the commands before it. Only times such as ``in 0.1 s`` may differ. Needs Docker.
"""

from __future__ import annotations

import re
import subprocess
import tempfile
from pathlib import Path

GUIDE = Path(__file__).parent.parent / "docs" / "quickstart.md"
END = "<!-- end of the tested part -->"
#: An optional "Save this as `name`:" line, and the block after it.
BLOCK = re.compile(r"(?:Save this as `(?P<name>[\w.]+)`:\n\n)?^```(?P<language>\w+)\n(?P<code>.*?)^```$", re.M | re.S)


def plain(output: str) -> str:
    """Remove what differs between runs."""
    lines = (re.sub(r"in \d+\.\d s$", "in 0.0 s", line.rstrip()) for line in output.strip().splitlines())
    return "\n".join(line for line in lines if line)


def run(code: str, directory: Path) -> str:
    """Run the commands, and stop at the first error."""
    print(f"$ {code}", flush=True)
    result = subprocess.run(["bash", "-euo", "pipefail", "-c", code], cwd=directory, stdout=subprocess.PIPE, text=True)
    print(result.stdout, flush=True)
    if result.returncode:
        raise SystemExit(f"the commands failed with the exit code {result.returncode}")
    return result.stdout


def main() -> None:
    text, found, _ = GUIDE.read_text(encoding="utf-8").partition(END)
    if not found:
        raise SystemExit(f"{GUIDE} has no line {END}")
    output, compared = "", 0
    with tempfile.TemporaryDirectory() as directory:
        for block in BLOCK.finditer(text):
            code = block["code"]
            if block["name"]:
                Path(directory, block["name"]).write_text(code, encoding="utf-8")
            elif block["language"] == "bash":
                output = run(code, Path(directory))
            elif block["language"] == "text":
                compared += 1
                if plain(code) != plain(output):
                    raise SystemExit(f"the guide shows another output:\n{code}")
    if not compared:
        raise SystemExit("the guide shows no output to compare")
    print(f"The quickstart works; {compared} outputs are as shown.")


if __name__ == "__main__":
    main()
