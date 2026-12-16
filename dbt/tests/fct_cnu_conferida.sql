-- Conferência da gold na Unimed CNU (339679) contra o levantamento das
-- fontes: no 2T2026, sinistralidade perto de 70% (eventos ~R$ 1,50 bi sobre
-- contraprestações ~R$ 2,13 bi); no 3T2026, ~1,71 milhão de beneficiários
-- médico-hospitalares. Pega erro de pivô das contas, de sinal ou de junção
-- com os beneficiários. Devolve uma linha por conferência que falhou.

with cnu as (

    select * from {{ ref('fct_operadora_trimestre') }}
    where registro_operadora = '339679'

)

select '2T2026 ausente' as conferencia
where not exists (select 1 from cnu where trimestre = '2026-04-01')

union all

select 'sinistralidade 2T2026 fora de 65%-75%'
from cnu
where trimestre = '2026-04-01'
  and (sinistralidade is null or sinistralidade not between 0.65 and 0.75)

union all

select 'beneficiários 3T2026 fora de 1,6-1,8 milhão'
from cnu
where trimestre = '2026-07-01'
  and (beneficiarios_medico_hospitalar is null
       or beneficiarios_medico_hospitalar not between 1.6e6 and 1.8e6)
