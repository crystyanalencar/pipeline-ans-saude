-- Cadastro de operadoras tipado e limpo. Uma linha por operadora por foto
-- diária (data_carga). A bronze guarda tudo em texto e o vazio como '';
-- aqui todo texto vazio vira nulo, para os testes de not_null valerem.

with fonte as (

    select * from {{ source('ans', 'cadop') }}

),

tipado as (

    select
        nullif(trim(registro_operadora), '')             as registro_operadora,
        nullif(trim(cnpj), '')                           as cnpj,
        nullif(trim(razao_social), '')                   as razao_social,
        nullif(trim(nome_fantasia), '')                  as nome_fantasia,
        nullif(trim(modalidade), '')                     as modalidade,
        nullif(trim(logradouro), '')                     as logradouro,
        nullif(trim(numero), '')                         as numero,
        nullif(trim(complemento), '')                    as complemento,
        nullif(trim(bairro), '')                         as bairro,
        nullif(trim(cidade), '')                         as cidade,
        nullif(trim(uf), '')                             as uf,
        nullif(trim(cep), '')                            as cep,
        nullif(trim(ddd), '')                            as ddd,
        nullif(trim(telefone), '')                       as telefone,
        nullif(trim(fax), '')                            as fax,
        nullif(trim(endereco_eletronico), '')            as email,
        nullif(trim(representante), '')                  as representante,
        nullif(trim(cargo_representante), '')            as cargo_representante,
        nullif(trim(regiao_de_comercializacao), '')::int as regiao_comercializacao,
        data_registro_ans::date                          as data_registro_ans,
        _data_carga                                      as data_carga

    from fonte

)

select * from tipado
