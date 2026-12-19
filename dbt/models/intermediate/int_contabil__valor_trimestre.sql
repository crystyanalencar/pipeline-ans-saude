-- Valor de cada conta de resultado (grupos 3 e 4) no trimestre, a partir dos
-- saldos acumulados no ano:
--   - com saldo inicial (2022 em diante): saldo final - saldo inicial;
--   - sem saldo inicial (até 2021): saldo final - saldo final do trimestre
--     anterior do mesmo ano (no 1º trimestre, o próprio saldo final).
--
-- Incremental por ano: como até 2021 um trimestre depende do anterior, a
-- republicação de um trimestre recalcula o ano inteiro dele. O delete+insert
-- com unique_key = ano apaga o ano no destino e grava de novo, o que também
-- tira contas que sumiram na republicação.
--
-- A chave (operadora, conta, trimestre) é garantida por índice único: o
-- Postgres recusa a duplicata no insert. Um teste unique do dbt varreria as
-- 15,7 milhões de linhas a cada execução (uns 5 minutos).

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='ano',
        on_schema_change='fail',
        indexes=[
            {'columns': ['ano']},
            {'columns': ['registro_operadora', 'cd_conta', 'trimestre'], 'unique': True}
        ]
    )
}}

with contas as (

    select
        *,
        extract(year from trimestre)::int as ano
    from {{ ref('stg_ans__contabil') }}
    where left(cd_conta, 1) in ('3', '4')
    {% if is_incremental() %}
      {#- Anos com algum trimestre cuja carga ainda não está aqui, lidos da
          tabela de controle antes da consulta principal. Os trimestres
          desses anos entram no SQL como valores fixos, que o Postgres casa
          com o índice de _trimestre da bronze.

          A comparação é trimestre a trimestre, e não com o maior
          carregado_em: o maior é nulo se a tabela nasceu vazia, e passaria
          por cima de uma carga que começou antes de outra e terminou depois.
          O lateral com limit 1 lê uma linha por trimestre. -#}
      {%- set consulta -%}
          select distinct extract(year from carga._trimestre)::int
          from {{ source('ans', 'contabil_cargas') }} as carga
          left join lateral (
              select destino.carregado_em
              from {{ this }} as destino
              where destino.ano = extract(year from carga._trimestre)::int
                and destino.trimestre = carga._trimestre
              limit 1
          ) as atual on true
          where atual.carregado_em is distinct from carga._carregado_em
          order by 1
      {%- endset -%}
      {%- set anos = run_query(consulta).columns[0].values() if execute else [] %}
      {%- if anos | length == 0 %}
      and false
      {%- else %}
      and trimestre in (
          {%- for ano in anos -%}
          '{{ ano }}-01-01', '{{ ano }}-04-01', '{{ ano }}-07-01', '{{ ano }}-10-01'
          {%- if not loop.last %}, {% endif -%}
          {%- endfor -%}
      )
      {%- endif %}
    {% endif %}

)

select
    registro_operadora,
    cd_conta,
    descricao,
    trimestre,
    ano,
    saldo_inicial,
    saldo_final,
    case
        when saldo_inicial is not null then saldo_final - saldo_inicial
        else saldo_final - coalesce(
            lag(saldo_final) over (
                partition by registro_operadora, cd_conta, ano
                order by trimestre
            ),
            0
        )
    end as valor_trimestre,
    carregado_em
from contas
