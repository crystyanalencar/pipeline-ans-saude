# pipeline-ans-saude

**Custo e receita das Unimeds, trimestre a trimestre, com dados abertos da
ANS.** O pipeline junta três fontes públicas que não foram feitas para trabalhar
juntas e entrega, para cada Unimed e trimestre, a receita, o custo assistencial,
a sinistralidade e o custo por beneficiário, com histórico e conferência de
qualidade.

Trabalho final da disciplina Orquestração de Workflows (PUC Minas), com Apache
Airflow, dbt e Postgres, tudo em Docker. Para rodar, vá direto a
[Como subir do zero](#como-subir-do-zero).

<!-- VIDEO: ao publicar, trocar LINK e tirar esta marcação de comentário.
**Vídeo de apresentação (9 min):** [assistir](LINK). Não precisa de login.
-->

## O problema e o contexto

As operadoras de plano de saúde enviam cadastro, contabilidade e número de
beneficiários à ANS (Agência Nacional de Saúde Suplementar), que publica tudo em
[dados abertos](https://dadosabertos.ans.gov.br/FTP/PDA/). É o material
necessário para acompanhar custo e receita do setor, mas ele não vem pronto para
análise. Uma pergunta simples, como "quanto esta Unimed gastou por beneficiário
em cada trimestre?", esbarra em uma dificuldade diferente em cada fonte:

| Fonte | Dificuldade | O que o pipeline faz |
|---|---|---|
| **Cadastro**, todo dia | Traz só a situação de hoje: quando uma operadora muda de nome ou de cidade, a versão anterior some | Guarda uma foto por dia e monta o histórico (CDC) |
| **Contabilidade**, por trimestre | Os valores vêm acumulados no ano, o formato mudou desde 2017 e trimestres antigos são republicados com o mesmo nome | Unifica os formatos, separa o valor de cada trimestre e recarrega o que foi republicado |
| **Beneficiários**, por mês | O ritmo é outro: para dividir o custo por pessoa, é preciso alinhar mês e trimestre | Usa o último mês do trimestre e calcula receita e custo por beneficiário |

Feito manualmente, esse trabalho se repetiria a cada publicação. O pipeline o
executa de forma automática e o valida com testes antes da camada final.

O recorte são as Unimeds: centenas de cooperativas independentes, cada uma com
registro próprio na ANS, o que permite compará-las entre si.

## Resultado

A tabela final tem 10.440 linhas: 290 Unimeds, ativas e canceladas, em 39
trimestres (1T2017 a 3T2026). As cinco maiores por receita no 3T2026:

| Operadora | Receita (R$ mi) | Custo assistencial (R$ mi) | Sinistralidade em 12 meses | Custo por beneficiário/mês (R$) |
|---|--:|--:|--:|--:|
| Unimed Belo Horizonte | 2.205 | 1.698 | 76,8% | 349 |
| Unimed CNU (Central Nacional) | 2.032 | 1.336 | 70,3% | 260 |
| Unimed Porto Alegre | 1.260 | 1.127 | 86,4% | 572 |
| Unimed Curitiba | 1.135 | 994 | 84,8% | 485 |
| Unimed Fortaleza | 867 | 762 | 86,7% | 695 |

Sinistralidade é a parte da receita gasta com atendimento. A mediana das
Unimeds no 3T2026, em 12 meses, é de 79,3%.

**Qualidade dos dados:** 9.825 das 10.440 linhas (94,1%) passaram em todas as
conferências. As outras 615 são publicadas com sinalização, e cada ocorrência
vira uma linha em `gold.inconsistencias`, com o motivo:

| Ponto a conferir | Ocorrências | Operadoras |
|---|--:|--:|
| Receita por beneficiário variou mais de 50% de um trimestre para o outro | 374 | 161 |
| Sinistralidade fora da faixa de 20% a 150% | 190 | 65 |
| Receita ou custo zerado ou negativo | 187 | 63 |
| Contabilidade sem beneficiários no trimestre | 65 | 27 |
| Operadora com contabilidade e sem cadastro | 9 | 9 |
| Conta que não fecha com a soma das filhas | 1 | 1 |

Uma linha pode ter mais de um ponto. A sinalização pede contexto, não aponta erro
da operadora: 25 das 27 sem beneficiários, por exemplo, são operadoras já
canceladas que seguiram entregando a contabilidade. O item "sem cadastro" olha
todas as operadoras da ANS, não só as Unimeds.

Números da carga de 19/12/2026. Eles mudam quando a ANS publica ou corrige
dados.

## Arquitetura

O projeto junta dois temas do enunciado: **arquitetura medalhão** (bronze,
silver e gold) e **CDC**, a captura de mudanças, no cadastro.

```mermaid
flowchart LR
  subgraph ans["Dados abertos da ANS"]
    f1["Cadastro<br/>ativas e canceladas"]
    f2["Contabilidade<br/>trimestral"]
    f3["Beneficiários<br/>mensal"]
  end

  subgraph ing["Airflow: ingestão"]
    d1["ingestao_cadop<br/>todo dia, 08:00"]
    d2["ingestao_contabil<br/>1 execução por trimestre"]
    d4["revisao_contabil<br/>segunda, 09:00"]
    d3["ingestao_beneficiarios<br/>todo dia, 08:30"]
  end

  subgraph dw["Postgres do projeto"]
    b[("bronze<br/>dado como a ANS publica")]
    s[("silver e snapshots<br/>dado limpo e histórico")]
    g[("gold<br/>métricas e inconsistências")]
    m[("meta.execucoes<br/>falhas e novas tentativas")]
  end

  t["transformacao_dbt<br/>dbt + testes, via Cosmos"]

  f1 --> d1
  f2 --> d2
  f2 --> d4
  f3 --> d3
  d1 --> b
  d2 --> b
  d4 --> b
  d3 --> b
  b -- "carga concluída<br/>dispara (asset)" --> t
  t --> s
  s --> g
  ing -. "callbacks" .-> m
  t -. "callbacks" .-> m
```

| Camada | O que guarda |
|---|---|
| `bronze` | O dado como veio, em texto, com a data da carga. O cadastro guarda uma foto por dia |
| `snapshots` | O CDC: cada versão do cadastro de uma operadora, com início e fim de validade |
| `silver` | Dado tipado e limpo, com os formatos antigos e novos da contabilidade unificados e o valor de cada trimestre separado do acumulado |
| `gold` | `fct_operadora_trimestre` (métricas), `dim_operadoras` (cadastro com histórico) e `inconsistencias` |

A transformação não tem horário. Cada carga, ao terminar, avisa o Airflow que a
bronze mudou (um *asset*), e isso dispara o dbt. Cada modelo é uma task, seguida
dos seus testes: se um teste estrutural falha, o que depende daquele modelo não
roda.

### Como cada requisito é atendido

| Requisito | Implementação |
|---|---|
| Agendamento ou trigger | Ingestões por cron; transformação por evento, quando a bronze é atualizada |
| Resiliência | Três novas tentativas com backoff exponencial nas ingestões, limite de 30 minutos por task e callbacks de falha. [Evidência com a fonte indisponível](docs/evidencias/README.md#3-resiliência-a-falhas) |
| Idempotência | Exclusão e inserção na mesma transação; testes automáticos carregam cada fonte duas vezes e comparam o resultado |
| Modularidade | Uma DAG por fonte, lógica de carga em módulos próprios e uma task por modelo do dbt |
| Persistência | Postgres dedicado aos dados, separado do banco de metadados do Airflow |
| Observabilidade | Interface do Airflow, falhas e novas tentativas em `meta.execucoes`, frescor das fontes e documentação do dbt |

## Ferramentas e por que cada uma

| Ferramenta | Justificativa | Alternativa descartada |
|---|---|---|
| **Apache Airflow 3.4.0**, com CeleryExecutor | Processamento em lote, com calendário, backfill e dependência entre camadas. A série 2 está em fim de vida desde abril de 2026 | Prefect: a integração do Airflow com o dbt, pelo Cosmos, atende melhor a este caso |
| **dbt Core 1.12.8** | Transformação em SQL com testes, histórico (`snapshot`) e documentação no mesmo projeto | |
| **Astronomer Cosmos 1.16.0** | Converte cada modelo do dbt em uma task, com retry e teste individuais | `dbt build` em uma única task: mais rápido, mas sem visibilidade nem reexecução por modelo |
| **Postgres 16.15** | Aceita escrita concorrente de vários contêineres | DuckDB: banco em arquivo, sem escrita concorrente entre processos |
| **Docker Compose** | Ambiente reproduzível, com versões fixas e um único comando de subida | |

O MLflow, opcional no enunciado, não foi usado porque o projeto não treina
modelos.

## Decisões técnicas

Resumo das principais decisões. O histórico completo está em
[`docs/decisoes.md`](docs/decisoes.md).

- **CDC por comparação de snapshots.** O cadastro não tem coluna de última
  atualização, o que impede a captura incremental por data. A bronze guarda uma
  foto por dia, e o `dbt snapshot` compara as versões com a estratégia `check`.
- **Idempotência por substituição de partição.** Cada carga exclui e regrava a
  sua partição lógica (dia, trimestre ou arquivo inteiro) em uma única transação.
  Em caso de falha, o rollback preserva o estado anterior. A `ingestao_cadop`
  rejeita a reexecução de datas passadas, pois a fonte publica apenas a foto do
  dia.
- **Qualidade em dois níveis.** Falhas estruturais, como chave duplicada ou campo
  obrigatório nulo, bloqueiam os modelos dependentes. Valores fora das regras de
  negócio são publicados com sinalização, para que a operadora não desapareça da
  comparação.
- **Carga condicional.** Beneficiários, operadoras canceladas e republicações da
  contabilidade são verificados pela data de publicação do arquivo. Sem
  alteração, não há recarga.
- **Ingestão e transformação desacopladas.** A transformação é disparada por
  assets, e não por horário, e só inicia após o término bem-sucedido de uma
  carga.
- **Validação em ambiente limpo.** A instalação a partir de um clone novo expôs
  um caso em que todas as execuções terminavam com sucesso e a gold ficava vazia.
  Além da correção, o teste `contabilidade_chega_na_gold` passou a reprovar
  quando um trimestre carregado não chega à camada final.

### Limitações

- O histórico do cadastro começa na primeira foto armazenada, porque a ANS não
  publica as anteriores. Trimestres mais antigos usam a primeira versão
  conhecida.
- As falhas são registradas no banco, sem notificação por e-mail ou mensagem.
- As credenciais padrão destinam-se apenas a desenvolvimento local.

## Como subir do zero

### Pré-requisitos

| Item | Requisito |
|---|---|
| Docker Compose | 2.24 ou superior |
| Memória disponível para o Docker | 4 GB no mínimo, 8 GB recomendados |
| Disco | Cerca de 4 GB para o histórico completo da contabilidade, além das imagens |
| Sistema | Linux ou WSL 2. Validado em x86_64 e ARM64 |

### Instalação

```bash
git clone https://github.com/crystyanalencar/pipeline-ans-saude.git
cd pipeline-ans-saude
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
```

`AIRFLOW_UID` define o UID dos processos do Airflow nos contêineres e o
proprietário dos arquivos nos diretórios montados (como `dags/`, `logs/` e
`config/`). Deve corresponder ao UID do usuário do host; sem a variável, é usado
o padrão `50000`.

Na primeira execução, dois serviços de inicialização preparam o ambiente:

| Serviço | Função |
|---|---|
| `airflow-init` | Constrói a imagem (`docker/Dockerfile`), migra o banco de metadados e cria o usuário da interface |
| `dw-schema` | Aplica o DDL de `docker/postgres-dw/init/`: tabelas da bronze e `meta.execucoes` |

O DDL é idempotente e reaplicado a cada `docker compose up`. Ele cria tabelas
novas em bancos existentes, mas não altera colunas de tabelas já criadas, o que
requer `ALTER TABLE`.

A instalação está concluída quando os oito serviços aparecem como `healthy`:

```bash
docker compose ps
```

| Acesso | Endereço | Usuário / senha |
|---|---|---|
| Interface do Airflow | <http://localhost:8080> | `airflow` / `airflow` |
| Postgres de dados (banco `ans`) | `localhost:5433` | `ans` / `ans` |

### Carga inicial

1. Verifique se as cinco DAGs foram registradas: `ingestao_beneficiarios`,
   `ingestao_cadop`, `ingestao_contabil`, `revisao_contabil` e
   `transformacao_dbt`. O registro pode levar cerca de um minuto após a subida.

   ```bash
   docker compose exec airflow-scheduler airflow dags list
   ```

2. Ative as DAGs, que são criadas pausadas:

   ```bash
   docker compose exec airflow-scheduler airflow dags unpause --treat-dag-id-as-regex -y '.*'
   ```

   A ativação inicia uma execução do cadastro, dos beneficiários e do último
   trimestre da contabilidade. Cada carga concluída dispara a
   `transformacao_dbt`; a gold permanece vazia até o término da carga da
   contabilidade.

3. Carregue os últimos cinco trimestres, necessários para a sinistralidade em 12
   meses e a variação entre trimestres (cerca de 2 minutos):

   ```bash
   docker compose exec airflow-scheduler airflow backfill create \
     --dag-id ingestao_contabil --from-date 2025-10-01 --to-date $(date +%F) \
     --max-active-runs 2
   ```

> **Horário da primeira ativação:** antes das 08:00 (horário de Brasília), a
> primeira execução da `ingestao_cadop` corresponde ao dia anterior e falha na
> validação de data. A execução agendada das 08:00 realiza a carga.

### Carregar o histórico da contabilidade

A `ingestao_contabil` cria uma execução por trimestre, no primeiro dia do
trimestre seguinte. Os períodos anteriores, desde 2017, são carregados por
backfill (cerca de 40 minutos e 4 GB no banco):

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id ingestao_contabil --from-date 2017-04-01 --to-date $(date +%F) \
  --max-active-runs 2
```

Sem o histórico, a transformação é executada normalmente, e o teste
`cnu_trimestres_de_referencia` emite um aviso sobre os trimestres de referência
ausentes (2019 e 2T2026).

### Variáveis de ambiente

Todas são opcionais e definidas no arquivo `.env`. O `.env.example` serve de
modelo.

| Variável | Padrão | Descrição |
|---|---|---|
| `AIRFLOW_UID` | `50000` | UID dos processos do Airflow e proprietário dos arquivos montados |
| `FERNET_KEY` | vazio | Chave de criptografia das conexões no banco de metadados. Geração: `openssl rand -base64 32 \| tr '+/' '-_'` |
| `DW_USER`, `DW_PASSWORD` | `ans`, `ans` | Credenciais do Postgres de dados |
| `AIRFLOW_PORT` | `8080` | Porta da interface do Airflow no host |
| `DW_HOST_PORT` | `5433` | Porta do Postgres de dados no host |

## Operação

### DAGs

| DAG | Agendamento | Comportamento |
|---|---|---|
| `ingestao_cadop` | Diário, 08:00 | Carrega a foto do cadastro e, se houver nova publicação, a lista de canceladas |
| `ingestao_beneficiarios` | Diário, 08:30 | Carrega a série mensal (cerca de 500 mil linhas) quando há nova publicação |
| `ingestao_contabil` | Dia 1º de janeiro, abril, julho e outubro, 08:00 | Aguarda a publicação do trimestre e realiza a carga |
| `revisao_contabil` | Segunda-feira, 09:00 | Recarrega trimestres republicados pela ANS |
| `transformacao_dbt` | Por asset | Executa freshness, modelos, snapshot, testes e documentação |

Horários de Brasília.

### Consulta aos resultados

A `gold.fct_operadora_trimestre` tem uma linha por operadora e trimestre, com
receita (conta 311), custo assistencial (conta 41), sinistralidade no trimestre e
em 12 meses, beneficiários médico-hospitalares e valores mensais por
beneficiário. Os atributos cadastrais vêm da `gold.dim_operadoras`, relacionada
por `operadora_sk`, com a situação (ativa ou cancelada) vigente em cada período.

```bash
docker compose exec postgres-dw psql -U ans -d ans -c "
  select d.razao_social, f.trimestre, f.sinistralidade_12m, f.custo_por_beneficiario_mes
  from gold.fct_operadora_trimestre f
  join gold.dim_operadoras d using (operadora_sk)
  where f.trimestre = '2026-07-01'
  order by f.receita desc nulls last
  limit 10"
```

Linhas fora das regras de negócio têm `tem_inconsistencia = true` e uma coluna
booleana por regra. A `gold.inconsistencias` detalha cada ocorrência. Regras
aplicadas, com limites configuráveis em `vars` no `dbt/dbt_project.yml`:

- fechamento das contas 311 e 41 com a soma das contas filhas;
- sinistralidade entre 20% e 150%;
- variação trimestral da receita por beneficiário de até 50%;
- receita e custo positivos;
- presença de beneficiários no trimestre;
- contabilidade anterior ao descredenciamento;
- operadora presente no cadastro de ativas ou de canceladas.

### Monitoramento

Falhas e novas tentativas são gravadas em `meta.execucoes` pelos callbacks do
Airflow:

```bash
docker compose exec postgres-dw psql -U ans -d ans -c "
  select registrado_em, dag_id, task_id, tentativa, estado, erro
  from meta.execucoes order by registrado_em desc limit 20"
```

A `transformacao_dbt` executa `dbt source freshness` antes dos modelos e
`dbt docs generate` ao final. Uma fonte atrasada marca a task de freshness como
falha, sem bloquear a transformação; esse estado é esperado até a primeira carga
de cada fonte. Os artefatos são gravados em `dbt/target/`, fora do controle de
versão:

| Artefato | Conteúdo |
|---|---|
| `sources.json` | Resultado do freshness |
| `index.html`, `catalog.json` | Site e catálogo da documentação |

Para servir a documentação em <http://localhost:8081>:

```bash
python3 -m http.server 8081 --directory dbt/target
```

### Testes

```bash
docker compose exec airflow-worker python -m unittest discover -s /opt/airflow/tests
```

Os testes de idempotência usam o banco temporário `ans_teste`, criado e removido
pela própria suíte no `postgres-dw`, que precisa estar em execução.

### Atualização da imagem

Após alterações no `docker/Dockerfile`:

```bash
docker compose up -d --build
```

### Encerramento

```bash
docker compose down
```

A opção `-v` remove também os volumes e, com eles, todos os dados carregados.

## Estrutura do repositório

```
dags/                 DAGs e módulos de carga de cada fonte
dbt/                  modelos, snapshot, plano de contas e testes de dados
docker/               imagem do Airflow e DDL do banco de dados
docs/decisoes.md      histórico das decisões de projeto
docs/evidencias/      capturas de tela da execução
tests/                testes em Python das cargas e dos callbacks
docker-compose.yaml   definição dos serviços
```
