-- Toda conta de resultado lançada pelas operadoras tem que pertencer a uma
-- conta do plano (pelos 3 primeiros dígitos) vigente no trimestre do
-- lançamento. Falha com conta que a ANS criou e ainda não está no seed, ou
-- com conta usada fora da vigência.

with lancadas as (

    select
        left(cd_conta, 3) as cd_conta,
        trimestre,
        count(*) as lancamentos
    from {{ ref('int_contabil__valor_trimestre') }}
    group by 1, 2

)

select lancadas.*
from lancadas
left join {{ ref('plano_contas') }} as plano
    on plano.cd_conta = lancadas.cd_conta
    and lancadas.trimestre >= plano.vigente_desde
    and (plano.vigente_ate is null or lancadas.trimestre <= plano.vigente_ate)
where plano.cd_conta is null
