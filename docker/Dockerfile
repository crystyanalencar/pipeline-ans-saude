FROM apache/airflow:3.4.0-python3.13

# Astronomer Cosmos no Python do Airflow, com o arquivo de constraints oficial
# da versão: ele fixa todas as dependências transitivas (pydantic, SQLAlchemy...).
# Repetir apache-airflow==${AIRFLOW_VERSION} impede o pip de trocar o Airflow.
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
 && pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "astronomer-cosmos==1.16.0" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt num venv separado: dbt e Airflow conflitam em dependências.
# requirements-dbt.txt é o lock (pip freeze) com todas as versões exatas;
# sem ele, o dbt-postgres aceita qualquer dbt-core < 2.0 (chegou a vir um beta).
# O venv fica fora de /opt/airflow porque o airflow-init faz chown -R nessa
# pasta a cada subida.
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
