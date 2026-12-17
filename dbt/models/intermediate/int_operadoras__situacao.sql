-- Linha do tempo da situação de cada operadora no registro da ANS (ativa ou
-- cancelada), com datas de negócio da própria ANS: o registro, que vem das
-- fotos de ativas e da lista de canceladas, e o descredenciamento, que só a
-- lista de canceladas tem. Uma linha por período sem mudança de situação;
-- valido_ate nulo indica o período atual.
--
-- As datas viram eventos, e cada evento abre um período que vai até o
-- seguinte. Uma operadora presente nas duas fontes gera o mesmo evento duas
-- vezes e o union o reduz a um, então os períodos não se sobrepõem por
-- construção. Todas as operadoras; o recorte fica na dimensão.

with eventos as (

    select registro_operadora, data_registro_ans as data, 'ativa' as situacao,
           null::text as motivo_descredenciamento
    from {{ ref('stg_ans__operadoras') }}

    union

    select registro_operadora, data_registro_ans, 'ativa', null
    from {{ ref('stg_ans__operadoras_canceladas') }}

    union

    select registro_operadora, data_descredenciamento, 'cancelada', motivo_descredenciamento
    from {{ ref('stg_ans__operadoras_canceladas') }}

),

mudancas as (

    -- Dois eventos seguidos com a mesma situação (data de registro corrigida
    -- entre fotos, por exemplo) não abrem período novo.
    select *
    from (
        select
            *,
            lag(situacao) over (partition by registro_operadora order by data) as situacao_anterior
        from eventos
    ) as e
    where situacao_anterior is distinct from situacao

)

select
    registro_operadora,
    situacao,
    motivo_descredenciamento,
    data                                                                    as valido_de,
    lead(data) over (partition by registro_operadora order by data)         as valido_ate
from mudancas
