-- O valor do trimestre não pode sair acumulado no ano. Duas conferências na
-- Unimed CNU (339679), uma para cada regra de cálculo:
--   1. 2T2026 (com saldo inicial): contraprestações (311) perto de R$ 2,13 bi
--      e eventos (41) perto de R$ 1,50 bi, como no levantamento das fontes.
--      Acumulado no semestre daria o dobro.
--   2. 2019 (sem saldo inicial): a soma dos quatro trimestres da conta 311
--      tem que fechar com o saldo final do 4º trimestre.
-- Devolve uma linha por conferência que falhou. Trimestre de referência ainda
-- não carregado não reprova aqui: quem avisa é cnu_trimestres_de_referencia.

with cnu as (

    select * from {{ ref('int_contabil__valor_trimestre') }}
    where registro_operadora = '339679'

),

segundo_tri_2026 as (

    select
        'faixa 2T2026 ' || cd_conta as conferencia,
        abs(valor_trimestre) as valor
    from cnu
    where trimestre = '2026-04-01' and cd_conta in ('311', '41')

),

faixa as (

    select conferencia from segundo_tri_2026
    where (conferencia like '%311' and valor not between 2.0e9 and 2.3e9)
       or (conferencia like '%41' and valor not between 1.4e9 and 1.6e9)
    union all
    select 'só uma das contas 311 e 41 no 2T2026'
    where (select count(*) from segundo_tri_2026) = 1

),

ano_2019 as (

    select
        sum(valor_trimestre) as soma_trimestres,
        max(saldo_final) filter (where trimestre = '2019-10-01') as saldo_dezembro,
        count(*) as trimestres
    from cnu
    where cd_conta = '311' and ano = 2019

),

fechamento as (

    select 'soma 2019 não fecha com o saldo de dezembro' as conferencia
    from ano_2019
    where trimestres = 4 and abs(soma_trimestres - saldo_dezembro) > 0.01

)

select conferencia from faixa
union all
select conferencia from fechamento
