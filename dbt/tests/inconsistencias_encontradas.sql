-- Aviso, não bloqueio: mostra no resultado do dbt (e na task do Airflow)
-- quantos problemas os dados da ANS trouxeram. A gold é publicada mesmo
-- assim, com as linhas marcadas em tem_inconsistencia.

{{ config(severity='warn') }}

select tipo, count(*) as casos
from {{ ref('inconsistencias') }}
group by tipo
