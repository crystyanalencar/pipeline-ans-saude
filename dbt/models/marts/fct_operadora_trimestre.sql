-- Resultado de cada operadora do recorte por trimestre: receita
-- (311 contraprestações líquidas), custo assistencial (41 eventos
-- indenizáveis), sinistralidade e valores por beneficiário.
--
-- Grão: operadora x trimestre com contabilidade publicada. Beneficiários
-- ausentes no trimestre deixam nulos os valores por beneficiário.
--
-- operadora_sk aponta para a versão do cadastro vigente no último dia do
-- trimestre. O histórico do cadastro só começa na primeira foto guardada, e a
-- ANS não publica fotos antigas; trimestre anterior a ela usa a primeira
-- versão conhecida.
--
-- Valores como a operadora publicou, sem abs(): receita ou custo negativo é
-- caso para a tabela de inconsistências, não para correção aqui.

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
    select
        *,
        (trimestre + interval '3 months' - interval '1 day')::date as fim_trimestre,
        sum(receita) over ultimos_12m            as receita_12m,
        sum(custo_assistencial) over ultimos_12m as custo_assistencial_12m,
        count(*) over ultimos_12m                as trimestres_12m
    from resultado
    window ultimos_12m as (
        partition by registro_operadora
        order by trimestre
        range between interval '9 months' preceding and current row
    )

),

versao_no_trimestre as (

    select
        janela.registro_operadora,
        janela.trimestre,
        dim.operadora_sk
    from janela
    join {{ ref('dim_operadoras') }} as dim
        on dim.registro_operadora = janela.registro_operadora
        and dim.valido_de <= janela.fim_trimestre
        and (dim.valido_ate is null or dim.valido_ate > janela.fim_trimestre)

),

primeira_versao as (

    select distinct on (registro_operadora)
        registro_operadora,
        operadora_sk
    from {{ ref('dim_operadoras') }}
    order by registro_operadora, valido_de

)

select
    coalesce(versao_no_trimestre.operadora_sk, primeira_versao.operadora_sk) as operadora_sk,
    janela.registro_operadora,
    janela.trimestre,
    janela.receita,
    janela.custo_assistencial,
    janela.custo_assistencial / nullif(janela.receita, 0)                    as sinistralidade,
    case when janela.trimestres_12m = 4 then janela.receita_12m end          as receita_12m,
    case when janela.trimestres_12m = 4 then janela.custo_assistencial_12m end
                                                                             as custo_assistencial_12m,
    case when janela.trimestres_12m = 4
        then janela.custo_assistencial_12m / nullif(janela.receita_12m, 0)
    end                                                                      as sinistralidade_12m,
    benef.beneficiarios_medico_hospitalar,
    benef.beneficiarios_total,
    -- Por beneficiário médico-hospitalar e por mês (trimestre / 3), a unidade
    -- usada para comparar operadoras de tamanhos diferentes.
    janela.receita / nullif(benef.beneficiarios_medico_hospitalar, 0) / 3   as receita_por_beneficiario_mes,
    janela.custo_assistencial / nullif(benef.beneficiarios_medico_hospitalar, 0) / 3
                                                                             as custo_por_beneficiario_mes
from janela
left join versao_no_trimestre
    on versao_no_trimestre.registro_operadora = janela.registro_operadora
    and versao_no_trimestre.trimestre = janela.trimestre
left join primeira_versao
    on primeira_versao.registro_operadora = janela.registro_operadora
left join {{ ref('int_beneficiarios__trimestre') }} as benef
    on benef.registro_operadora = janela.registro_operadora
    and benef.trimestre = janela.trimestre
