"""Assets compartilhados entre as DAGs.

Um asset representa um dado que uma task produz. A DAG que o produz declara o
asset em `outlets`; a DAG que depende dele usa o asset como `schedule` e roda
quando ele é atualizado, sem horário fixo.
"""

from airflow.sdk import Asset

# Fotos diárias do cadastro de operadoras na bronze (ingestao_cadop).
BRONZE_CADOP = Asset("bronze.cadop")

# Operadoras canceladas na bronze (ingestao_cadop), lista acumulada.
BRONZE_CADOP_CANCELADAS = Asset("bronze.cadop_canceladas")

# Demonstrações contábeis na bronze (ingestao_contabil e revisao_contabil).
BRONZE_CONTABIL = Asset("bronze.contabil")

# Beneficiários por operadora na bronze (ingestao_beneficiarios).
BRONZE_BENEFICIARIOS = Asset("bronze.beneficiarios")
