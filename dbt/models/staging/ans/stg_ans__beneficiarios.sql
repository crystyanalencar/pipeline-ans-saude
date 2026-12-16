-- Beneficiários por operadora, mês e tipo de carteira, tipados. A bronze
-- guarda o arquivo mais recente da ANS, que traz a série mensal inteira.

with fonte as (

    select * from {{ source('ans', 'beneficiarios') }}

)

select
    nullif(trim(cd_operadora), '')                  as registro_operadora,
    nullif(trim(gr_modalidade), '')                 as modalidade,
    nullif(trim(cobertura), '')                     as cobertura,
    nullif(trim(vigencia_plano), '')                as vigencia_plano,
    nullif(trim(gr_contratacao), '')                as contratacao,
    nullif(trim(tipo_financiamento), '')            as tipo_financiamento,
    to_date(nullif(trim(mes), ''), 'YYYYMM')        as mes,
    to_date(nullif(trim(id_cmpt), ''), 'YYYYMM')    as competencia,
    nullif(trim(nr_benef), '')::integer             as beneficiarios,
    _publicado_em                                   as publicado_em,
    _carregado_em                                   as carregado_em
from fonte
