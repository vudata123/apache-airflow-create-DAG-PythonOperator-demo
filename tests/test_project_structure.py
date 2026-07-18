from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags"


def _parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def test_dag_files_are_valid_python() -> None:
    for dag_file in DAGS.glob("*.py"):
        _parse(dag_file)


def test_expected_dag_ids_and_python_operator_exist() -> None:
    intro = (DAGS / "my_first_python_etl_dag.py").read_text(encoding="utf-8")
    practice = (DAGS / "etl_server_access_log_processing.py").read_text(encoding="utf-8")
    assert 'dag_id="my-first-python-etl-dag"' in intro
    assert 'dag_id="etl-server-logs-dag"' in practice
    assert "PythonOperator" in intro
    assert "PythonOperator" in practice


def test_no_generated_runtime_files_are_committed() -> None:
    forbidden_suffixes = {".log", ".db", ".pyc"}
    committed_files = [
        path for path in ROOT.rglob("*")
        if path.is_file() and "__pycache__" not in path.parts and ".pytest_cache" not in path.parts
    ]
    assert not [path for path in committed_files if path.suffix in forbidden_suffixes]
