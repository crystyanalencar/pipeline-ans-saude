# Decisões de projeto

Este arquivo conta como o pipeline foi tomando forma: o que testei, o que deu
errado, o que questionei e o que escolhi em cada ponto. O
[`README.md`](../README.md) descreve o que o pipeline faz e como subir; aqui
fica o caminho até lá, inclusive o que deixei de lado.

## Tema e pergunta de negócio

O enunciado sugeria, entre outros temas, CDC e arquitetura medalhão. Juntei os
dois sobre os dados abertos da ANS, que são públicos, reais e publicados pelas
próprias operadoras de plano de saúde: cadastro, contabilidade e número de
beneficiários. Queria um domínio próximo do trabalho que pretendo fazer,
análise de custo e receita em saúde suplementar, e não um conjunto de dados de
exemplo.

Escolhi as Unimed porque o sistema é formado por centenas de cooperativas
independentes, cada uma com registro próprio na ANS, e compará-las entre si é
uma análise natural, que também mantém o volume de dados sob controle. A
Unimed CNU fica em destaque. A pergunta que o pipeline responde é, para cada
Unimed e trimestre, quanto entra de receita, quanto sai de custo assistencial,
quanto isso representa por beneficiário e onde os dados enviados à ANS não
batem entre si. Por isso o pipeline só publica a camada final depois de passar
pelos testes, e o que falha vira linha numa tabela de inconsistências.

Antes de escrever código, defini o propósito do trabalho em três objetivos,
nesta ordem: entregar a disciplina, dominar Airflow e dbt para o mercado em
geral e manter a aderência ao domínio de saúde suplementar. O domínio serve às
ferramentas, e não o contrário: um acréscimo de escopo só entraria se também
exercitasse um recurso de Airflow ou de dbt que valesse mostrar.

## Levantamento das fontes

Antes de desenhar as camadas, baixei e abri cada arquivo da ANS. O cadastro de
operadoras (`Relatorio_cadop.csv`) é um arquivo só, separado por `;`, cuja
única data é a de registro da operadora na ANS. Não existe coluna de última
atualização: o arquivo é uma foto do dia. Foi isso que definiu o CDC. Sem uma
coluna como `updated_at`, a estratégia `timestamp` do `dbt snapshot` não
serve, e a única forma de saber o que mudou é guardar a foto de cada dia e
comparar o valor das colunas com a foto anterior, que é a estratégia `check`.
A consequência é que o histórico depende de a ingestão rodar todo dia, porque
a ANS não guarda as fotos antigas.

Para o recorte, não achei uma lista oficial das cooperativas Unimed. Filtrei
pela razão social contendo "UNIMED" e conferi contra a modalidade: das 262
cooperativas médicas, 258 são Unimed. Ficaram de fora quatro operadoras com
Unimed no nome e outra modalidade (medicina de grupo, odontologia de grupo,
seguradora), porque a estrutura de custo delas distorceria a comparação entre
cooperativas. As federações e centrais, como a CNU, ficam, marcadas numa coluna
derivada do nome para comparar singular com singular. O filtro vai numa
variável do dbt, e não fixo no SQL, para que trocar ou ampliar o recorte, por
exemplo para as seguradoras de saúde, seja mudar um valor.

As demonstrações contábeis vêm num zip por trimestre e trouxeram duas
armadilhas. Os saldos são acumulados no ano, então o valor de um trimestre é o
saldo final menos o inicial; somar direto dobraria receita e custo. E o
formato muda com o tempo: comparando 2017 com 2026, o arquivo antigo vem em
outra codificação, com a data em outro formato, sem aspas e sem a coluna de
saldo inicial. A camada de staging precisa normalizar os dois. Já nessa
primeira leitura apareceram problemas reais nos dados, como contas-mãe cujo
saldo não fecha com a soma das filhas e operadoras com contabilidade que não
estão no cadastro de ativas, que são exatamente os casos da tabela de
inconsistências.

Para beneficiários, troquei de fonte. A primeira que encontrei era microdado
por município, com centenas de megabytes por mês; achei outra, um CSV único já
agregado por operadora, com a série mensal desde 2017, e uso o último mês de
cada trimestre, que é como a ANS reporta a posição da carteira. Também tinha
planejado cruzar o custo contábil com o mapa assistencial (SIP), mas ao abrir
o arquivo vi que ele não identifica a operadora, só agregados do setor, e
descartei o cruzamento. O período ficou de 2017 em diante, onde as fontes se
sobrepõem.

## Infraestrutura

Comecei pelo compose oficial do Airflow e precisei escolher a versão. Em aula
usamos a 2.9.3, mas todo o Airflow 2 está em fim de vida desde abril de 2026,
sem correção nem de segurança, e a 2.9.3 está no limite mínimo suportado pelo
Astronomer Cosmos. Fiquei com a 3.4.0, que é a versão para a qual o mercado
está indo, fixada no `.env`.

Para integrar o Airflow com o dbt, pedi uma pesquisa das opções antes de
decidir. A mais simples era rodar `dbt build` numa task só, com o
BashOperator: rápida, mas uma caixa-preta, em que uma falha obriga a refazer o
projeto inteiro. Escolhi o Cosmos, que transforma cada modelo do dbt numa task
do Airflow, com o teste logo depois. Assim o retry é só do modelo que falhou, e
um teste reprovado aparece na tela bloqueando o que vem depois, que é a porta
de qualidade do projeto. O custo é ser mais lento e ter uma dependência a
mais. `dbt source freshness` e `dbt docs generate` não são modelos e ficam no
BashOperator. Deixei combinado comigo mesmo um plano B: se a instalação do
Cosmos travasse por mais de meio dia, eu voltaria ao `dbt build` no Bash, sem
mudar nada no projeto dbt.

O dbt foi instalado num venv separado dentro da imagem do Airflow, porque os
dois exigem versões diferentes das mesmas bibliotecas Python, como o pydantic.
O venv ficou em `/home/airflow/dbt_venv`, e não em `/opt/airflow`, porque o
`airflow-init` faz `chown -R` nessa pasta a cada subida e passaria a percorrer
centenas de megabytes toda vez. Fiquei no dbt Core 1.12.8, a última versão
estável da série 1, mesmo com o aviso de que a 2 é o padrão para instalações
novas: o Cosmos e o material do curso são em cima da 1, e trocar a base perto
da entrega seria risco sem ganho.

Para os dados do projeto subi um segundo Postgres, separado do banco de
metadados do Airflow, para ficar claro o que é dado do negócio e o que é do
orquestrador. Considerei o DuckDB, que é colunar e mais rápido para análise,
mas ele é um arquivo, e vários containers escrevendo no mesmo arquivo por um
volume compartilhado trazem problema de permissão e de concorrência. Um
servidor Postgres aceita os workers do Celery e o dbt escrevendo ao mesmo
tempo.

Dois problemas só apareceram quando simulei a máquina de quem vai avaliar,
apagando a imagem e subindo tudo do zero. O primeiro foi o build: com `build`
e `image` no bloco comum do compose, cada serviço tentava construir a mesma tag
em paralelo e falhava com `image ... already exists`. Na minha máquina, com a
imagem já criada, o erro não aparecia. Deixei só o `airflow-init`
construindo, e os demais serviços usam a mesma imagem sem tentar baixá-la, o
que também garante que todos rodam exatamente a mesma versão. O segundo foram
as versões: fixar só o `dbt-postgres` não bastou, porque ele aceita qualquer
`dbt-core` abaixo da 2.0 e, por citar uma versão candidata, faz o pip aceitar
pré-versões. Sem fixar, veio um beta. Passei a fixar tudo: as imagens do
Postgres e do Redis por versão exata, o Cosmos com o arquivo de constraints
oficial do Airflow e o dbt por um lock gerado com `pip freeze`.

Também quis que o projeto subisse sem nenhum arquivo de configuração. As
credenciais do banco têm valor padrão de desenvolvimento dentro do próprio
compose, e o `.env` é opcional, só para sobrescrever; o `.env.example` fica no
repositório. Se o banco dependesse de um `.env` que não vem com o clone, quem
clonasse não subiria nada. Por padrão o compose falha quando o `.env` não
existe, então marquei o arquivo como não obrigatório, o que exige o Compose
2.24 ou mais recente, como está no README.

## Ingestão do cadastro de operadoras

Antes de escrever a primeira DAG, perguntei se todas as imagens estavam
fixadas como eu tinha convencionado para os trabalhos. Estavam, mas a base do
Airflow usava a tag `apache/airflow:3.4.0`, que não diz qual Python vem dentro.
Conferi no Docker Hub que `3.4.0` e `3.4.0-python3.13` apontam para o mesmo
digest e troquei para a segunda. A imagem é a mesma, só que agora o `FROM`
mostra o Python do qual o build depende, já que o arquivo de constraints do
Airflow é escolhido pela versão dele.

A conexão com o banco do projeto ficou numa variável `AIRFLOW_CONN_ANS_DW` no
compose, e não cadastrada pela interface. Assim ela vem junto com o clone e
quem for avaliar não precisa configurar nada para a DAG rodar. Dentro da rede
do compose o host é o nome do serviço, `postgres-dw`, na porta interna 5432; a
5433 é só a porta publicada para acessar o banco da minha máquina.

Separei a DAG em duas tasks, uma que baixa o arquivo e outra que carrega na
bronze. Com o CeleryExecutor cada task pode rodar num worker diferente, então
o CSV baixado precisa estar num lugar que todos enxerguem. Montei a pasta
`data/` do projeto nos containers do Airflow, e com isso o arquivo original de
cada dia também fica guardado caso eu precise reprocessar a bronze. Num clone
limpo a pasta não existe e o Docker a cria como root, mas o `airflow-init`
roda como root e faz `chown` em todo o `/opt/airflow`, então ela passa ao
usuário do Airflow antes de qualquer task.

O `Relatorio_cadop.csv` é uma foto do dia, sem coluna de última atualização.
Pelo cabeçalho `Last-Modified` vi que a ANS reescreve o arquivo por volta das
06:30, e agendei a DAG para as 08:00 no horário de Brasília. Cada execução
grava a foto inteira em `bronze.cadop` com a data de carga, e é da comparação
entre essas fotos que o `dbt snapshot` vai tirar o histórico de mudanças.

Como o arquivo é sempre a foto de hoje, desliguei o `catchup` e fiz a DAG
recusar a reexecução de uma run de outro dia, porque ela gravaria a foto de
hoje com uma data antiga. A data de carga é calculada no fuso de Brasília a
partir do `run_after`, que existe tanto na execução agendada quanto na manual;
o relógio do container está em UTC e, depois das 21h, já estaria no dia
seguinte. Esse problema eu já tinha visto na Atividade 03 com o Prefect.

Na bronze todas as colunas entram como texto, e a tipagem fica para o dbt. Se
a ANS mandar um valor fora do padrão, a carga não quebra e o problema aparece
num teste, onde dá para tratar. O layout, por outro lado, é conferido: se o
cabeçalho mudar, a task falha em vez de gravar colunas trocadas. Para a
idempotência, o `DELETE` da data e o `INSERT` da foto acontecem na mesma
transação, então rodar o mesmo dia de novo substitui a foto em vez de
duplicá-la.

A primeira execução baixou o arquivo, mas a carga falhou com
`'Connection' object has no attribute 'encoding'`. Fui ao log da task na
interface e o traceback terminava dentro do `execute_values`, do psycopg2,
procurando um atributo que toda conexão do psycopg2 tem. A conexão não era do
psycopg2: no Airflow 3.4, com SQLAlchemy 2, o `PostgresHook` entrega uma
conexão do psycopg 3. Troquei o `execute_values` pelo `executemany` do cursor,
que faz parte da interface padrão de banco do Python e funciona com os dois
drivers. A task estava configurada com três retries a cada 5 minutos: a
segunda tentativa ainda pegou o código antigo e falhou de novo, e a terceira,
que começou depois que salvei a correção, gravou a foto de 13/12 com as 1.099
operadoras ativas. Como o worker lê o arquivo da DAG a cada tentativa, não
precisei reiniciar nada, e a run terminou com sucesso sem intervenção.
