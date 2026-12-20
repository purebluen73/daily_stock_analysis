#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
SMOKE_SCRATCH="$PWD/.smoke-scratch"
mkdir -p "$SMOKE_SCRATCH"
trap 'rm -rf "$SMOKE_SCRATCH"' EXIT
export TMPDIR="$SMOKE_SCRATCH"
PYTHON="${PYTHON:-python3}"
"$PYTHON" - <<'PY'
import os
from pathlib import Path
import subprocess

tracked = subprocess.check_output(["git", "ls-files", "-z", "--", "*.py"])
sources = [Path(os.fsdecode(entry)) for entry in tracked.split(b"\0") if entry]
existing = [source for source in sources if source.is_file()]
for source in existing:
    compile(source.read_bytes(), str(source), "exec")
print(f"compiled {len(existing)} tracked Python files")
PY
"$PYTHON" -m unittest discover -s tests -p 'test_config_loader.py'
"$PYTHON" -c "import main_fusion, tg_bot, data_fetcher; print('import_ok')"
echo "smoke ok"
