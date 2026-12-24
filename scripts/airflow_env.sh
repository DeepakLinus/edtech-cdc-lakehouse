# Usage: source scripts/airflow_env.sh   (from the repo root)
export REPO_DIR="$PWD"
export AIRFLOW_HOME="$REPO_DIR/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$REPO_DIR/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
af() { PATH="$REPO_DIR/.venv-airflow/bin:$PATH" "$REPO_DIR/.venv-airflow/bin/airflow" "$@"; }
