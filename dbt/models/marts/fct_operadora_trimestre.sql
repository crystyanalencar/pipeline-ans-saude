-- Resultado de cada operadora do recorte por trimestre: receita
-- (311 contraprestações líquidas), custo assistencial (41 eventos
-- indenizáveis), sinistralidade e valores por beneficiário.
--
-- Grão: operadora x trimestre com contabilidade publicada. Beneficiários
-- ausentes no trimestre deixam nulos os valores por beneficiário.
--
-- operadora_sk aponta para a versão do cadastro vigente no último dia do
-- trimestre, incluindo as operadoras já canceladas. Sem versão vigente nesse
-- dia, vale a última que começou antes dele (a operadora saiu do cadastro de
-- ativas e ainda não entrou na lista de canceladas); trimestre anterior ao
-- início do histórico usa a primeira versão conhecida.
--
-- A situação no trimestre vem da linha do tempo de situação, e não da versão
-- da dimensão: o período 'cancelada' começa na data do descredenciamento, e a
-- dimensão parte esse período sempre que um atributo muda.
--
-- Valores como a operadora publicou, sem abs(): receita ou custo negativo é
-- caso para a tabela de inconsistências, não para correção aqui.
--
-- Regras de negócio (colunas booleanas no fim) não bloqueiam a publicação:
-- marcam a linha, e gold.inconsistencias detalha cada caso. Os limites ficam
-- em vars do projeto.

with resultado as (

    select
        registro_operadora,
        trimestre,
        sum(valor_trimestre) filter (where cd_conta = '311') as receita,
        sum(valor_trimestre) filter (where cd_conta = '41')  as custo_assistencial
    from {{ ref('int_contabil__valor_trimestre') }}
    where cd_conta in ('311', '41')
      and registro_operadora in (select registro_operadora from {{ ref('dim_operadoras') }})
    group by 1, 2

),

janela as (

    -- Últimos 12 meses: soma dos 4 trimestres até o atual. Só vale com os 4
    -- presentes; a janela por intervalo não estica sobre trimestre faltante.
    -- A contagem é por conta: um trimestre com receita e sem custo não pode
    -- entrar numa razão que soma 4 trimestres de um lado e 3 do outro.
    select
        *,
        (trimestre + interval '3 months' - interval '1 day')::date as fim_trimestre,
        sum(receita) over ultimos_12m            as receita_12m,
        sum(custo_assistencial) over ultimos_12m as custo_assistencial_12m,
        count(receita) over ultimos_12m          as trimestres_receita_12m,
        count(custo_assistencial) over ultimos_12m
                                                 as trimestres_custo_12m,
        lag(trimestre) over (
            partition by registro_operadora order by trimestre
        ) = trimestre - interval '3 months'      as anterior_consecutivo
    from resultado
    window ultimos_12m as (
        partition by registro_operadora
        order by trimestre
        range between interval '9 months' preceding and current row
    )

),

versao_no_trimestre as (

    -- Os intervalos da dimensão não se sobrepõem, então a última versão que
    -- começou até o fim do trimestre é a vigente nesse dia, se houver; senão,
    -- a última antes dele. Nenhuma começou ainda: a primeira.
    select
        janela.registro_operadora,
        janela.trimestre,
        versao.operadora_sk
    from janela
    cross join lateral (
        select dim.operadora_sk
        from {{ ref('dim_operadoras') }} as dim
        where dim.registro_operadora = janela.registro_operadora
        order by
            dim.valido_de <= janela.fim_trimestre desc,
            case when dim.valido_de <= janela.fim_trimestre then dim.valido_de end desc,
            dim.valido_de
        limit 1
    ) as versao

),

situacao_no_trimestre as (

    select
        janela.registro_operadora,
        janela.trimestre,
        situacao.situacao,
        situacao.valido_de as situacao_desde
    from janela
    join {{ ref('int_operadoras__situacao') }} as situacao
        on situacao.registro_operadora = janela.registro_operadora
        and situacao.valido_de <= janela.fim_trimestre
        and (situacao.valido_ate is null or situacao.valido_ate > janela.fim_trimestre)

),

metricas as (

    select
        versao_no_trimestre.operadora_sk,
        situacao_no_trimestre.situacao                                           as situacao_no_trimestre,
        -- Trimestre inteiro depois do descredenciamento; o trimestre em que a
        -- operadora saiu ainda tem operação legítima.
        coalesce(situacao_no_trimestre.situacao = 'cancelada'
            and janela.trimestre >= situacao_no_trimestre.situacao_desde, false) as publicou_apos_cancelamento,
        janela.registro_operadora,
        janela.trimestre,
        janela.anterior_consecutivo,
        janela.receita,
        janela.custo_assistencial,
        janela.custo_assistencial / nullif(janela.receita, 0)                    as sinistralidade,
        case when janela.trimestres_receita_12m = 4 then janela.receita_12m end  as receita_12m,
        case when janela.trimestres_custo_12m = 4 then janela.custo_assistencial_12m end
                                                                                 as custo_assistencial_12m,
        case when janela.trimestres_receita_12m = 4 and janela.trimestres_custo_12m = 4
            then janela.custo_assistencial_12m / nullif(janela.receita_12m, 0)
        end                                                                      as sinistralidade_12m,
        benef.beneficiarios_medico_hospitalar,
        benef.beneficiarios_total,
        -- Por beneficiário médico-hospitalar e por mês (trimestre / 3), a
        -- unidade usada para comparar operadoras de tamanhos diferentes.
        janela.receita / nullif(benef.beneficiarios_medico_hospitalar, 0) / 3   as receita_por_beneficiario_mes,
        janela.custo_assistencial / nullif(benef.beneficiarios_medico_hospitalar, 0) / 3
                                                                                 as custo_por_beneficiario_mes
    from janela
    left join versao_no_trimestre
        on versao_no_trimestre.registro_operadora = janela.registro_operadora
        and versao_no_trimestre.trimestre = janela.trimestre
    left join situacao_no_trimestre
        on situacao_no_trimestre.registro_operadora = janela.registro_operadora
        and situacao_no_trimestre.trimestre = janela.trimestre
    left join {{ ref('int_beneficiarios__trimestre') }} as benef
        on benef.registro_operadora = janela.registro_operadora
        and benef.trimestre = janela.trimestre

),

variacao as (

    -- Variação da receita por beneficiário contra o trimestre imediatamente
    -- anterior; nula se ele falta, para não comparar com um ano atrás.
    select
        *,
        case when anterior_consecutivo then
            receita_por_beneficiario_mes / nullif(
                lag(receita_por_beneficiario_mes) over (
                    partition by registro_operadora order by trimestre
                ), 0
            ) - 1
        end as variacao_receita_por_beneficiario
    from metricas

),

fechamento as (

    select distinct registro_operadora, trimestre
    from {{ ref('int_contabil__fechamento') }}

),

regras as (

    select
        variacao.*,
        coalesce(variacao.receita <= 0 or variacao.custo_assistencial <= 0, true)
            as receita_ou_custo_nao_positivo,
        coalesce(variacao.sinistralidade not between {{ var('sinistralidade_min') }}
            and {{ var('sinistralidade_max') }}, false)
            as sinistralidade_fora_da_faixa,
        coalesce(abs(variacao.variacao_receita_por_beneficiario) > {{ var('variacao_max') }}, false)
            as variacao_atipica,
        variacao.beneficiarios_medico_hospitalar is null
            as sem_beneficiarios,
        fechamento.registro_operadora is not null
            as conta_nao_fecha
    from variacao
    left join fechamento
        on fechamento.registro_operadora = variacao.registro_operadora
        and fechamento.trimestre = variacao.trimestre

)

select
    operadora_sk,
    registro_operadora,
    trimestre,
    situacao_no_trimestre,
    receita,
    custo_assistencial,
    sinistralidade,
    receita_12m,
    custo_assistencial_12m,
    sinistralidade_12m,
    beneficiarios_medico_hospitalar,
    beneficiarios_total,
    receita_por_beneficiario_mes,
    custo_por_beneficiario_mes,
    variacao_receita_por_beneficiario,
    receita_ou_custo_nao_positivo,
    sinistralidade_fora_da_faixa,
    variacao_atipica,
    sem_beneficiarios,
    conta_nao_fecha,
    publicou_apos_cancelamento,
    receita_ou_custo_nao_positivo
        or sinistralidade_fora_da_faixa
        or variacao_atipica
        or sem_beneficiarios
        or conta_nao_fecha
        or publicou_apos_cancelamento as tem_inconsistencia
from regras
