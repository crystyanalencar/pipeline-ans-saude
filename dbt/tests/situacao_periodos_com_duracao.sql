-- Todo período de situação cobre pelo menos um dia: registro e
-- descredenciamento na mesma data, ou fora de ordem, não podem gerar período
-- vazio (que repetiria a chave e quebraria o cruzamento com os atributos).
select registro_operadora, situacao, valido_de, valido_ate
from {{ ref('int_operadoras__situacao') }}
where valido_ate is not null and valido_ate <= valido_de
