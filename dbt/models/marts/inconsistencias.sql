-- Pontos a conferir nos dados publicados pela ANS: uma linha por ocorrência.
-- As regras por operadora e trimestre vêm das colunas booleanas da
-- fct_operadora_trimestre (definidas só lá); o fechamento de contas traz a
-- conta e os valores; operadora sem cadastro vem da contabilidade inteira,
-- de qualquer modalidade, porque sem cadastro não há como saber se é Unimed.
-- Cadastro aqui é o de ativas ou a lista de canceladas.

with fct as (

    select * from {{ ref('fct_operadora_trimestre') }}
    where tem_inconsistencia

),

por_trimestre as (

    select
        'receita_ou_custo_nao_positivo' as tipo,
        registro_operadora,
        trimestre,
        null::text                      as cd_conta,
        least(receita, custo_assistencial) as valor_encontrado,
        'receita ' || coalesce(receita::text, 'ausente')
            || ', custo ' || coalesce(custo_assistencial::text, 'ausente') as detalhe
    from fct where receita_ou_custo_nao_positivo

    union all

    select
        'sinistralidade_fora_da_faixa',
        registro_operadora,
        trimestre,
        null,
        sinistralidade,
        'sinistralidade de ' || round(sinistralidade * 100, 1) || '%, faixa de '
            || {{ var('sinistralidade_min') }} * 100 || '% a '
            || {{ var('sinistralidade_max') }} * 100 || '%'
    from fct where sinistralidade_fora_da_faixa

    union all

    select
        'variacao_atipica',
        registro_operadora,
        trimestre,
        null,
        variacao_receita_por_beneficiario,
        'receita por beneficiário variou ' || round(variacao_receita_por_beneficiario * 100, 1)
            || '% sobre o trimestre anterior'
    from fct where variacao_atipica

    union all

    select
        'sem_beneficiarios',
        registro_operadora,
        trimestre,
        null,
        null,
        'contabilidade sem beneficiários médico-hospitalares no trimestre'
    from fct where sem_beneficiarios

    union all

    select
        'publicou_apos_cancelamento',
        registro_operadora,
        trimestre,
        null,
        null,
        'contabilidade de trimestre posterior ao descredenciamento da operadora'
    from fct where publicou_apos_cancelamento

),

fechamento as (

    select
        'conta_nao_fecha' as tipo,
        f.registro_operadora,
        f.trimestre,
        f.cd_conta,
        f.valor_mae - f.soma_filhas as valor_encontrado,
        'conta ' || f.cd_conta || ' = ' || f.valor_mae || ', soma das filhas = '
            || coalesce(f.soma_filhas::text, 'sem filhas') as detalhe
    from {{ ref('int_contabil__fechamento') }} as f
    where f.registro_operadora in (select registro_operadora from {{ ref('dim_operadoras') }})

),

sem_cadastro as (

    -- Uma linha por operadora, no último trimestre com contabilidade.
    select
        'operadora_sem_cadastro' as tipo,
        c.registro_operadora,
        max(c.trimestre)         as trimestre,
        null::text               as cd_conta,
        null::numeric            as valor_encontrado,
        'contabilidade de ' || min(c.trimestre) || ' a ' || max(c.trimestre)
            || ' sem a operadora no cadastro de ativas nem no de canceladas' as detalhe
    from {{ ref('int_contabil__valor_trimestre') }} as c
    where c.cd_conta = '311'
      and c.registro_operadora not in (
          select registro_operadora from {{ ref('stg_ans__operadoras') }}
          union
          select registro_operadora from {{ ref('stg_ans__operadoras_canceladas') }}
      )
    group by c.registro_operadora

)

select * from por_trimestre
union all
select * from fechamento
union all
select * from sem_cadastro
