-- Os intervalos de uma operadora na dim_operadoras não podem se sobrepor:
-- se dois valessem no mesmo dia, o fato do trimestre se ligaria às duas
-- versões e duplicaria. Devolve cada par sobreposto.

select
    a.registro_operadora,
    a.valido_de as inicio_a,
    a.valido_ate as fim_a,
    b.valido_de as inicio_b,
    b.valido_ate as fim_b
from {{ ref('dim_operadoras') }} as a
join {{ ref('dim_operadoras') }} as b
    on b.registro_operadora = a.registro_operadora
    and b.operadora_sk <> a.operadora_sk
    and b.valido_de >= a.valido_de
    and (a.valido_ate is null or b.valido_de < a.valido_ate)
