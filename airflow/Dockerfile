FROM astrocrpublic.azurecr.io/runtime:3.4-1


## Need to setup a separate venv for airflow in which we can install exact dbt packages which exist in the project root 
RUN python -m venv dbt_venv && \
    source dbt_venv/bin/activate && \
    pip install --no-cache-dir dbt-core==1.12.7 dbt-postgres==1.11.0 && \
    deactivate