-- Cadastro de operadoras tipado e limpo. Uma linha por operadora por foto
-- diária (data_carga). A bronze guarda tudo em texto e o vazio como ''.

with fonte as (

    select * from {{ source('ans', 'cadop') }}

),

tipado as (

    select
        registro_operadora,
        cnpj,
        razao_social,
        nullif(trim(nome_fantasia), '')                  as nome_fantasia,
        modalidade,
        nullif(trim(logradouro), '')                     as logradouro,
        nullif(trim(numero), '')                         as numero,
        nullif(trim(complemento), '')                    as complemento,
        nullif(trim(bairro), '')                         as bairro,
        cidade,
        uf,
        cep,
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
