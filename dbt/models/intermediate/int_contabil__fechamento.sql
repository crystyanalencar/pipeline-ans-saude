-- Contas da gold (311 receita, 41 custo assistencial) cujo valor no trimestre
-- não fecha com a soma das filhas diretas (311 com as contas de 4 dígitos
-- 311x, 41 com as de 3 dígitos 41x). Uma linha por conta que não fecha.
--
-- Só esses dois nós: abaixo deles a árvore tem 5,7 milhões de linhas, e
-- conferir todos os níveis em toda execução pesaria mais que o resto da
-- transformação. Tolerância de R$ 1 para arredondamento.

{{ config(materialized='table') }}

with filhas as (

    select
        registro_operadora,
        trimestre,
        left(cd_conta, length(cd_conta) - 1) as cd_conta_mae,
        sum(valor_trimestre)                 as soma_filhas
    from {{ ref('int_contabil__valor_trimestre') }}
    where cd_conta like '311_' or cd_conta like '41_'
    group by 1, 2, 3

)

select
    mae.registro_operadora,
    mae.trimestre,
    mae.cd_conta,
    mae.valor_trimestre       as valor_mae,
    filhas.soma_filhas
from {{ ref('int_contabil__valor_trimestre') }} as mae
left join filhas
    on filhas.registro_operadora = mae.registro_operadora
    and filhas.trimestre = mae.trimestre
    and filhas.cd_conta_mae = mae.cd_conta
where mae.cd_conta in ('311', '41')
  and (filhas.soma_filhas is null or abs(mae.valor_trimestre - filhas.soma_filhas) > 1)
