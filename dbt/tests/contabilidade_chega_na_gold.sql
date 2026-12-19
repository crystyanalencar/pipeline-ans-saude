-- Todo trimestre de contabilidade carregado na bronze tem que aparecer na
-- gold. Sem esta conferência, uma gold vazia passa em todos os outros testes,
-- que só olham as linhas que existem.
--
-- Carga recente fica de fora: ela pode ter chegado com a transformação já em
-- andamento, e quem a publica é a execução seguinte. Devolve uma linha por
-- trimestre que falta.

select carga._trimestre as trimestre, carga._carregado_em as carregado_em
from {{ source('ans', 'contabil_cargas') }} as carga
where carga._carregado_em < now() - interval '{{ var("carga_recente_minutos") }} minutes'
  and not exists (
      select 1
      from {{ ref('fct_operadora_trimestre') }} as fato
      where fato.trimestre = carga._trimestre
  )
