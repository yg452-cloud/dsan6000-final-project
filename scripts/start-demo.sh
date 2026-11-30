#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/demo-env.sh"
cd "$PROJECT_ROOT"
mkdir -p "$AIRFLOW_HOME"
airflow db migrate > "$AIRFLOW_HOME/migrate.log" 2>&1
"$PROJECT_PYTHON" - <<'PY'
import json, os, secrets, subprocess
from pathlib import Path
path = Path(os.environ['AIRFLOW_HOME']) / 'ui-credentials.json'
if not path.exists():
    credentials = {'username': 'admin', 'password': secrets.token_urlsafe(18)}
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as handle:
        json.dump(credentials, handle)
    result = subprocess.run(['airflow', 'users', 'create', '--username', credentials['username'],
        '--password', credentials['password'], '--firstname', 'Project', '--lastname', 'Admin',
        '--role', 'Admin', '--email', 'admin@example.invalid'], capture_output=True, text=True)
    if result.returncode:
        path.unlink()
        raise RuntimeError('Airflow admin creation failed: ' + result.stderr[-1000:])
PY
running() { [ -f "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null; }
if ! running "$AIRFLOW_HOME/scheduler.pid"; then
  airflow scheduler --daemon --pid "$AIRFLOW_HOME/scheduler.pid" \
    --stdout "$AIRFLOW_HOME/scheduler.stdout" --stderr "$AIRFLOW_HOME/scheduler.stderr"
fi
if ! running "$AIRFLOW_HOME/webserver.pid"; then
  airflow webserver --daemon --pid "$AIRFLOW_HOME/webserver.pid" \
    --stdout "$AIRFLOW_HOME/webserver.stdout" --stderr "$AIRFLOW_HOME/webserver.stderr"
fi
if ! running "$AIRFLOW_HOME/streamlit.pid"; then
  "$PROJECT_PYTHON" - <<'PY'
import os, subprocess, sys
from pathlib import Path
home = Path(os.environ['AIRFLOW_HOME'])
with (home / 'streamlit.log').open('a') as log:
    process = subprocess.Popen([sys.executable, '-m', 'streamlit', 'run', 'app/Home.py',
        '--server.address', '127.0.0.1', '--server.port', '8501', '--browser.gatherUsageStats', 'false'],
        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
(home / 'streamlit.pid').write_text(str(process.pid) + '\n')
PY
fi
echo 'Streamlit: http://localhost:8501 (forward port 8501)'
echo 'Airflow: http://localhost:8082 (forward port 8082)'
echo "Airflow login: $AIRFLOW_HOME/ui-credentials.json"
