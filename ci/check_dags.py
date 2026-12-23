"""Import every DAG in a folder with Airflow and fail on import errors.

Usage: python check_dags.py <dags_folder> [expected_dag_id ...]
"""
import sys

from airflow.models import DagBag

dags_folder = sys.argv[1]
expected = sys.argv[2:]

bag = DagBag(dag_folder=dags_folder, include_examples=False)

if bag.import_errors:
    for path, err in bag.import_errors.items():
        print(f"IMPORT ERROR in {path}:\n{err}")
    sys.exit(1)

missing = [dag_id for dag_id in expected if dag_id not in bag.dags]
if missing:
    print(f"Expected DAGs not found: {missing}; found: {sorted(bag.dags)}")
    sys.exit(1)

print(f"OK: {len(bag.dags)} DAG(s) imported: {sorted(bag.dags)}")
