#!/usr/bin/env bash
# 本地（无 Docker）启动脚本：自动创建 .venv 并安装依赖后运行 uvicorn
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -d .venv ]; then
  python3 -m venv .venv || true
fi
if ! .venv/bin/python -m pip --version >/dev/null 2>&1; then
  echo "[run.sh] venv 中没有 pip，使用 get-pip.py 引导 ..."
  curl -sS https://bootstrap.pypa.io/get-pip.py -o /tmp/get-pip-drill.py
  .venv/bin/python /tmp/get-pip-drill.py
fi
.venv/bin/python -m pip install -q -r requirements.txt
exec .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}"
