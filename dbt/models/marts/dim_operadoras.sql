-- Dimensão de operadoras do recorte (cooperativas médicas Unimed), com o
-- histórico do snapshot: uma linha por versão do cadastro. valido_ate nulo
-- indica a versão atual. A linha que o snapshot grava quando a operadora sai
-- do cadastro (dbt_is_deleted) fica de fora: ela só fecha a versão anterior.

with versoes as (

    select * from {{ ref('snap_ans__operadoras') }}
    where dbt_is_deleted = 'False'

),

recorte as (

    select * from versoes
    where modalidade = '{{ var("recorte_modalidade") }}'
      and razao_social ilike '%{{ var("recorte_razao_social") }}%'

)

select
    dbt_scd_id                                            as operadora_sk,
    registro_operadora,
    cnpj,
    razao_social,
    nome_fantasia,
    cidade,
    uf,
    registro_operadora = '{{ var("operadora_destaque") }}' as eh_destaque,
    dbt_valid_from                                        as valido_de,
    dbt_valid_to                                          as valido_ate,
    dbt_valid_to is null                                  as eh_atual
from recorte
