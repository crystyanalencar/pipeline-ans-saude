-- Beneficiários de cada operadora por trimestre: a posição da carteira no
-- último mês do trimestre, somando todos os tipos de carteira. A cobertura
-- fica separada porque o custo assistencial médico se divide pelos
-- beneficiários médico-hospitalares, e não pelos odontológicos.
--
-- Trimestre cujo último mês ainda não foi publicado não aparece.

{{ config(materialized='table') }}

select
    registro_operadora,
    date_trunc('quarter', mes)::date                                        as trimestre,
    sum(beneficiarios) filter (where cobertura = 'Médico-hospitalar')       as beneficiarios_medico_hospitalar,
    sum(beneficiarios) filter (where cobertura = 'Odontológico')            as beneficiarios_odontologico,
    sum(beneficiarios)                                                      as beneficiarios_total,
    max(competencia)                                                        as competencia
from {{ ref('stg_ans__beneficiarios') }}
where extract(month from mes) in (3, 6, 9, 12)
group by 1, 2
