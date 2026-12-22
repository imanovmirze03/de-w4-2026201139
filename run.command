#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONUTF8=1
mkdir -p .tools logs screenshots
if [ -n "${W4_VENV:-}" ]; then
    source "$W4_VENV/bin/activate"
else
if [ ! -x .tools/bin/uv ]; then python3 -m pip install --target "$PWD/.tools" uv; fi
export UV_PYTHON_INSTALL_DIR="$PWD/.tools/python"
if [ ! -x .venv/bin/python ]; then .tools/bin/uv venv --python 3.11 .venv; fi
source .venv/bin/activate
fi
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export AIRFLOW__CORE__TASK_RUNNER=mac_runner.MacTaskRunner
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
export AIRFLOW__WEBSERVER__WORKERS=1
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False
export AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=90
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export W4_MODE=http
export W4_DATA="$PWD"
export NO_PROXY=localhost,127.0.0.1
export no_proxy="$NO_PROXY"
export AIRFLOW__CORE__DONOT_PICKLE=True
dag=week4_2026201139
if [ -z "${W4_VENV:-}" ] && [ ! -f .tools/installed ]; then
    curl -fsSL --retry 3 https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt -o .tools/constraints.txt
    .tools/bin/uv pip install 'apache-airflow==2.10.5' -c .tools/constraints.txt
    .tools/bin/uv pip install 'pyarrow==19.0.1' 'apache-airflow==2.10.5'
    python -c 'import airflow, pyarrow'
    touch .tools/installed
fi
airflow db migrate
airflow dags reserialize -S "$PWD/dags"
if [ ! -f .airflow/local-pass ]; then
    umask 077
    pw=$(python -c 'import secrets;print(secrets.token_urlsafe(15))')
    airflow users create -u mirza -p "$pw" -f Mirza -l Imanov -r Admin -e mirza@example.invalid
    printf "%s" "$pw" > .airflow/local-pass
fi
show_ui() {
    echo "Airflow: http://127.0.0.1:8080/dags/$dag/grid"
    echo "User: mirza | Parol yalnız lokal .airflow/local-pass faylındadır."
    echo "Parolu kopyalamaq üçün yeni terminalda pbcopy < $PWD/.airflow/local-pass"
    echo "Şəkilləri çəkənədək bu pəncərəni açıq saxla. Bitəndə Ctrl+C bas."
    airflow webserver -H 127.0.0.1 -p 8080 > .airflow/ui.log 2>&1
}
if [ "${1:-}" = ui ]; then show_ui; exit; fi
python -u mock_api_w4.py 2026201139 &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT
sleep 1
kill -0 "$server" || { echo "8000 portunu yoxla"; exit 1; }
for page in 1 2 8; do
    curl --max-time 8 -sS -i "http://127.0.0.1:8000/v1/readings?date=2026-11-03&page=$page&per_page=20" > ".tools/probe$page.txt"
    head -n 5 ".tools/probe$page.txt"
    sleep 2
done
if [ -f logs/pipeline.log ]; then cp logs/pipeline.log ".tools/previous-$(date +%s).log"; fi
python -u run.py --demo
airflow dags backfill "$dag" -s 2026-11-01 -e 2026-11-07 --reset-dagruns -y
python verify_airflow.py
python report.py
echo '$ whoami'
whoami
echo '$ date'
date
echo "ID 2026201139 | week4_2026201139 | 7 runs OK"
python - <<'PY'
import json
r=[json.loads(s) for s in open('logs/pipeline.log')]
x=[row for row in r if row['event']=='idempotent'][-1]
print('2026-11-01 COUNT(*)',x['first'],'->',x['second'],'| 7 gün: 42 Gold')
PY
show_ui
