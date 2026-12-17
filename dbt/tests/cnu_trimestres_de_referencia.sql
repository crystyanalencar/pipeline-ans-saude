-- Aviso quando os trimestres usados nas conferências da Unimed CNU ainda não
-- foram carregados (clone novo antes do backfill da contabilidade). Sem
-- eles as conferências não têm o que comparar e passam; com eles, um valor
-- errado continua reprovando.

{{ config(severity='warn') }}

with cnu as (

    select trimestre, cd_conta
    from {{ ref('int_contabil__valor_trimestre') }}
    where registro_operadora = '{{ var("operadora_destaque") }}'
      and cd_conta = '311'
      and (ano = 2019 or trimestre = '2026-04-01')

)

select 'contabilidade 2T2026 não carregada' as falta
where not exists (select 1 from cnu where trimestre = '2026-04-01')

union all

select 'contabilidade de 2019 incompleta'
where (select count(*) from cnu where extract(year from trimestre) = 2019) < 4

union all

select 'beneficiários do 3T2026 não carregados'
where not exists (
    select 1 from {{ ref('int_beneficiarios__trimestre') }}
    where registro_operadora = '{{ var("operadora_destaque") }}'
      and trimestre = '2026-07-01'
)
