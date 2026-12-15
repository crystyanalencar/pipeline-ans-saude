-- Demonstrações contábeis tipadas. Uma linha por operadora, conta e
-- trimestre. Os saldos são acumulados no ano; o valor do trimestre sai no
-- int_contabil__valor_trimestre. O trimestre vem da carga (_trimestre), que
-- é igual nos três formatos de data da fonte.

with fonte as (

    select * from {{ source('ans', 'contabil') }}

)

select
    nullif(trim(reg_ans), '')                                       as registro_operadora,
    nullif(trim(cd_conta_contabil), '')                             as cd_conta,
    nullif(trim(descricao), '')                                     as descricao,
    _trimestre                                                      as trimestre,
    replace(nullif(trim(vl_saldo_inicial), ''), ',', '.')::numeric  as saldo_inicial,
    replace(nullif(trim(vl_saldo_final), ''), ',', '.')::numeric    as saldo_final,
    _publicado_em                                                   as publicado_em,
    _carregado_em                                                   as carregado_em
from fonte
