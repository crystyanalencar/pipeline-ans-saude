-- Foto de um único dia do cadastro: entrada do snapshot, que exige uma linha
-- por operadora. Sem var, usa a foto mais recente; para carregar um dia
-- específico: --vars '{data_carga: "2026-12-13"}'.

select *
from {{ ref('stg_ans__operadoras') }}
where data_carga = {% if var('data_carga', none) %}
    '{{ var("data_carga") }}'::date
{% else %}
    (select max(data_carga) from {{ ref('stg_ans__operadoras') }})
{% endif %}
