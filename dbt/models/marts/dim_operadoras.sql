-- Dimensão de operadoras do recorte (cooperativas médicas Unimed), ativas e
-- canceladas, com duas linhas do tempo cruzadas:
--   - situação (ativa ou cancelada), com as datas de registro e de
--     descredenciamento da ANS (int_operadoras__situacao);
--   - atributos do cadastro (razão social, cidade...), com o histórico do
--     snapshot, que começa na primeira foto guardada.
-- Cada linha é um intervalo em que nenhuma das duas muda. valido_ate nulo
-- indica a versão atual.
--
-- A primeira versão do snapshot vale desde o registro: a ANS não publica fotos
-- antigas, e ela é o melhor retrato conhecido do período anterior. Operadora
-- cancelada sem versão vigente no snapshot recebe os atributos da lista de
-- canceladas, a partir do fim da última versão que o snapshot tiver.

with snapshot as (

    -- A linha que o snapshot grava quando a operadora sai do cadastro
    -- (dbt_is_deleted) só fecha a versão anterior.
    select * from {{ ref('snap_ans__operadoras') }}
    where dbt_is_deleted = 'False'

),

versoes_snapshot as (

    select
        registro_operadora,
        cnpj,
        razao_social,
        nome_fantasia,
        modalidade,
        cidade,
        uf,
        case
            when row_number() over (
                partition by registro_operadora order by dbt_valid_from
            ) > 1 then dbt_valid_from::date
        end                     as atributos_de,
        dbt_valid_to::date      as atributos_ate
    from snapshot

),

versoes_canceladas as (

    select
        c.registro_operadora,
        c.cnpj,
        c.razao_social,
        c.nome_fantasia,
        c.modalidade,
        c.cidade,
        c.uf,
        (
            select max(s.dbt_valid_to)::date
            from snapshot as s
            where s.registro_operadora = c.registro_operadora
        )                       as atributos_de,
        null::date              as atributos_ate
    from {{ ref('stg_ans__operadoras_canceladas') }} as c
    where not exists (
        select 1 from snapshot as s
        where s.registro_operadora = c.registro_operadora
          and s.dbt_valid_to is null
    )

),

versoes as (

    select * from versoes_snapshot
    union all
    select * from versoes_canceladas

),

cruzado as (

    -- Interseção de cada versão de atributos com cada período de situação que
    -- a cruza. greatest e least ignoram nulo no Postgres: início nulo é
    -- "desde sempre" e fim nulo é "até hoje".
    select
        versoes.*,
        situacao.situacao,
        situacao.motivo_descredenciamento,
        greatest(versoes.atributos_de, situacao.valido_de) as valido_de,
        least(versoes.atributos_ate, situacao.valido_ate)  as valido_ate
    from versoes
    join {{ ref('int_operadoras__situacao') }} as situacao
        on situacao.registro_operadora = versoes.registro_operadora
        and (versoes.atributos_de is null or situacao.valido_ate is null
             or versoes.atributos_de < situacao.valido_ate)
        and (versoes.atributos_ate is null or versoes.atributos_ate > situacao.valido_de)

),

positivos as (

    -- Duas versões do snapshot no mesmo dia (o mesmo dia de cadastro
    -- recarregado com conteúdo diferente) viram datas iguais: a primeira dá
    -- um intervalo de duração zero, que não representa nenhum dia e repetiria
    -- a chave (registro, valido_de) da seguinte.
    select * from cruzado
    where valido_ate is null or valido_ate > valido_de

),

recorte as (

    select * from positivos
    where modalidade = '{{ var("recorte_modalidade") }}'
      and razao_social ilike '%{{ var("recorte_razao_social") }}%'

)

select
    md5(registro_operadora || '|' || valido_de)                  as operadora_sk,
    registro_operadora,
    cnpj,
    razao_social,
    nome_fantasia,
    cidade,
    uf,
    situacao,
    motivo_descredenciamento,
    registro_operadora = '{{ var("operadora_destaque") }}'       as eh_destaque,
    valido_de,
    valido_ate,
    valido_ate is null                                           as eh_atual
from recorte
