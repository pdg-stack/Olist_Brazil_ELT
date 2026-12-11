"""CI check: every DAG file in airflow/dags must import without errors."""
import sys
from airflow.models import DagBag

bag = DagBag(dag_folder="airflow/dags")
if bag.import_errors:
    for path, error in bag.import_errors.items():
        print(f"IMPORT ERROR in {path}:\n{error}")
    sys.exit(1)
print(f"OK: {len(bag.dags)} DAGs loaded: {sorted(bag.dags)}")