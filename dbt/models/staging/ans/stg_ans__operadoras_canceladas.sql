-- Operadoras que saíram do registro da ANS, tipadas. Uma linha por operadora.
-- Mesmo tratamento do cadastro de ativas: texto vazio vira nulo.

with fonte as (

    select * from {{ source('ans', 'cadop_canceladas') }}

),

tipado as (

    select
        nullif(trim(registro_operadora), '')             as registro_operadora,
        nullif(trim(cnpj), '')                           as cnpj,
        nullif(trim(razao_social), '')                   as razao_social,
        nullif(trim(nome_fantasia), '')                  as nome_fantasia,
        nullif(trim(modalidade), '')                     as modalidade,
        nullif(trim(cidade), '')                         as cidade,
        nullif(trim(uf), '')                             as uf,
        data_registro_ans::date                          as data_registro_ans,
        data_descredenciamento::date                     as data_descredenciamento,
        nullif(trim(motivo_do_descredenciamento), '')    as motivo_descredenciamento,
        _publicado_em                                    as publicado_em

    from fonte

)

select * from tipado
