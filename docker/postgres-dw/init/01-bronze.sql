-- Tabelas da bronze, criadas pelo Postgres na primeira subida (volume vazio).
-- Existem antes de qualquer carga, para o dbt rodar sobre tabela vazia em vez
-- de falhar com "relation does not exist" quando a ingestão de uma fonte ainda
-- não rodou. As DAGs só gravam nelas; mudança de coluna entra aqui.
-- Tudo entra como texto; a tipagem fica na staging do dbt.

CREATE SCHEMA IF NOT EXISTS bronze;

-- Cadastro de operadoras: uma foto por dia (_data_carga).
CREATE TABLE IF NOT EXISTS bronze.cadop (
    registro_operadora text,
    cnpj text,
    razao_social text,
    nome_fantasia text,
    modalidade text,
    logradouro text,
    numero text,
    complemento text,
    bairro text,
    cidade text,
    uf text,
    cep text,
    ddd text,
    telefone text,
    fax text,
    endereco_eletronico text,
    representante text,
    cargo_representante text,
    regiao_de_comercializacao text,
    data_registro_ans text,
    _data_carga date NOT NULL,
    _carregado_em timestamptz NOT NULL DEFAULT now()
);

-- Operadoras canceladas: lista acumulada, substituída inteira a cada
-- publicação nova (_publicado_em).
CREATE TABLE IF NOT EXISTS bronze.cadop_canceladas (
    registro_operadora text,
    cnpj text,
    razao_social text,
    nome_fantasia text,
    modalidade text,
    logradouro text,
    numero text,
    complemento text,
    bairro text,
    cidade text,
    uf text,
    cep text,
    ddd text,
    telefone text,
    fax text,
    endereco_eletronico text,
    representante text,
    cargo_representante text,
    regiao_de_comercializacao text,
    data_registro_ans text,
    data_descredenciamento text,
    motivo_do_descredenciamento text,
    _publicado_em timestamptz NOT NULL,
    _carregado_em timestamptz NOT NULL DEFAULT now()
);

-- Demonstrações contábeis: um bloco de linhas por trimestre.
CREATE TABLE IF NOT EXISTS bronze.contabil (
    data text,
    reg_ans text,
    cd_conta_contabil text,
    descricao text,
    vl_saldo_inicial text,
    vl_saldo_final text,
    _trimestre date NOT NULL,
    _publicado_em timestamptz NOT NULL,
    _carregado_em timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS contabil_trimestre ON bronze.contabil (_trimestre);

-- Controle de cargas da contabilidade: uma linha por trimestre, gravada na
-- mesma transação da carga. A revisão de republicações e o incremental do dbt
-- consultam esta tabela em vez de varrer a bronze.
CREATE TABLE IF NOT EXISTS bronze.contabil_cargas (
    _trimestre date PRIMARY KEY,
    _publicado_em timestamptz NOT NULL,
    _carregado_em timestamptz NOT NULL DEFAULT now(),
    linhas integer NOT NULL,
    arquivo text NOT NULL
);

-- Beneficiários: arquivo único com a série mensal, substituído inteiro.
CREATE TABLE IF NOT EXISTS bronze.beneficiarios (
    cd_operadora text,
    gr_modalidade text,
    cobertura text,
    vigencia_plano text,
    gr_contratacao text,
    tipo_financiamento text,
    mes text,
    id_cmpt text,
    nr_benef text,
    _publicado_em timestamptz NOT NULL,
    _carregado_em timestamptz NOT NULL DEFAULT now()
);
