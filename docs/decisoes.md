# Decisões de projeto

Como o pipeline foi tomando forma: o que testei, o que deu errado e o que
escolhi em cada ponto. O [`README.md`](../README.md) descreve o que ele faz e
como subir.

## Tema e pergunta de negócio

Juntei dois temas sugeridos no enunciado, CDC e arquitetura medalhão, sobre os
dados abertos da ANS, publicados pelas próprias operadoras de plano de saúde.
Queria um domínio próximo do trabalho que pretendo fazer, análise de custo e
receita em saúde suplementar, em vez de um conjunto de dados de exemplo.

Escolhi as Unimed porque são centenas de cooperativas independentes, cada uma
com registro próprio na ANS, e compará-las entre si é natural. A pergunta é,
para cada Unimed e trimestre, quanto entra de receita, quanto sai de custo
assistencial e quanto isso dá por beneficiário. Os dados são públicos, mas estão
em três fontes com ritmos e formatos diferentes, e juntá-las é o problema que o
pipeline resolve. A camada final só é publicada depois dos testes, e o que pede
conferência vai para uma tabela de inconsistências.

A prioridade do trabalho é dominar Airflow e dbt; o domínio de saúde serve às
ferramentas, e um acréscimo de escopo só entra se exercitar um recurso delas
que valha mostrar.

## Levantamento das fontes

O cadastro de operadoras é uma foto do dia, sem coluna de última atualização.
Isso definiu o CDC: sem `updated_at`, a estratégia `timestamp` do
`dbt snapshot` não serve, e uso a `check`, comparando a foto de cada dia com a
anterior. O histórico depende de a ingestão rodar todo dia, porque a ANS não
guarda as fotos antigas.

Sem lista oficial das cooperativas, filtrei a razão social por "UNIMED" e
conferi contra a modalidade: ficaram as 258 cooperativas médicas e saíram
quatro de outras modalidades, cuja estrutura de custo distorceria a
comparação. O filtro é uma variável do dbt, para o recorte mudar sem reescrever
SQL.

A contabilidade trimestral tem saldos acumulados no ano (o trimestre é saldo
final menos inicial) e mudou de formato entre 2017 e 2026, então a staging
normaliza os dois. A primeira leitura já mostrou casos reais para a tabela de
inconsistências: contas-mãe que não fecham com as filhas e operadoras sem
cadastro.

Para beneficiários, troquei o microdado por município, pesado demais, por um
CSV já agregado por operadora. Descartei o cruzamento com o mapa assistencial
(SIP) porque ele não identifica a operadora. O período começa em 2017, onde as
fontes se sobrepõem.

## Infraestrutura

Usei o Airflow 3.4.0 em vez da 2.9.3 usada na disciplina, porque todo o Airflow 2
está em fim de vida desde abril de 2026.

Para integrar com o dbt, pedi uma pesquisa das opções e escolhi o Cosmos, que
transforma cada modelo numa task: o retry é só do modelo que falhou, e um teste
reprovado bloqueia o que vem depois na própria tela. Descartei o `dbt build`
numa task só, mais rápido mas uma caixa-preta, e o deixei como plano B.

O dbt (1.12.8, última estável da série 1, que é a do Cosmos e do curso) roda
num venv separado dentro da imagem, porque disputa versões de bibliotecas com
o Airflow. Os dados ficam num Postgres separado do banco de metadados.
Descartei o DuckDB porque é um arquivo, e vários containers escrevendo nele dá
problema de concorrência.

Dois problemas só apareceram ao simular a máquina do avaliador, subindo do
zero: os serviços construíam a mesma imagem em paralelo e falhavam, e o pip
instalou um beta do dbt porque só o `dbt-postgres` estava fixado. Passei a
construir a imagem só no `airflow-init` e a fixar todas as versões, inclusive
as dependências por lock. O `.env` é opcional, com padrões de desenvolvimento
no compose, para o clone subir sem configuração.

## Ingestão do cadastro de operadoras

Ao conferir se tudo estava fixado, vi que a tag `apache/airflow:3.4.0` não diz
o Python. Troquei por `3.4.0-python3.13`, que tem o mesmo digest, para o
`FROM` mostrar a versão de que o build depende.

A conexão com o banco vem de uma variável `AIRFLOW_CONN_ANS_DW` no compose,
para chegar junto com o clone. A DAG tem duas tasks, baixar e carregar, e como
no Celery cada uma pode rodar num worker diferente, o CSV fica na pasta
`data/` montada em todos; o arquivo original de cada dia também fica guardado
para reprocessar.

A ANS reescreve o arquivo por volta das 06:30, então a DAG roda às 08:00 no
horário de Brasília e grava a foto em `bronze.cadop` com a data de carga.
Desliguei o `catchup` e a DAG recusa reexecutar uma run de outro dia, porque
gravaria a foto de hoje com data antiga. A data sai no fuso de Brasília, já que
o container está em UTC.

Na bronze tudo entra como texto, e a tipagem fica para o dbt. O cabeçalho é
conferido, para uma mudança de layout falhar em vez de gravar colunas trocadas.
O `DELETE` e o `INSERT` do dia acontecem na mesma transação, então reexecutar
substitui a foto.

A primeira carga falhou com `'Connection' object has no attribute 'encoding'`.
Pelo log da task vi que o `PostgresHook` do Airflow 3.4 entrega uma conexão do
psycopg 3, e eu tinha usado o `execute_values`, do psycopg2. Troquei pelo
`executemany`, que funciona com os dois. O retry fez o resto: a terceira
tentativa, já com a correção salva, gravou as 1.099 operadoras sem eu
reiniciar nada.

Para provar a idempotência, disparei a DAG de novo no mesmo dia: continuou com
1.099 linhas, e o `_carregado_em` de todas passou para o horário da segunda
execução.

## Projeto dbt

O dbt usa um `profiles.yml` dentro do projeto, que também serve ao Cosmos, para
eu poder rodar `dbt debug`, `run` e `test` manualmente no container, exatamente como
o Airflow roda. Descartei montar o perfil pelo Cosmos a partir da conexão
`ans_dw`, que evitaria repetir a credencial, mas deixaria o dbt sem perfil na
linha de comando. Para não ter valores em dois lugares, o `profiles.yml` só lê
variáveis `DW_*`, sem padrão, definidas no compose ao lado da conexão.

O enunciado fala em bronze, silver e gold, e o dbt organiza o projeto em
`staging` e `marts`. Usei as duas convenções: as pastas do dbt seguem a dele e
os schemas no banco seguem o medalhão, com uma macro que usa o schema
configurado sem o prefixo que o dbt acrescenta por padrão. O *source* se chama
`ans`, a origem do dado, e não `bronze`, que é só o schema onde ele está.

A silver do cadastro é uma view: tipa as colunas, troca texto vazio por nulo e
mantém registro, CNPJ e CEP como texto, porque são códigos. Os testes conferem
que cada operadora aparece uma vez por foto e que a modalidade está entre as
conhecidas, para uma modalidade nova não tirar operadoras do recorte sem
aviso.

## Revisão antes de seguir

Com a ingestão e a silver do cadastro prontas, parei para conferir se o
projeto fazia sentido até ali, antes de repetir o padrão nas outras fontes, e
pedi um code review. Vieram cinco achados. Um foi refutado: dizia que, com a
pilha desligada às 08:00, a foto do dia se perderia; o código do agendador e a
própria primeira run, que rodou quase quatro horas depois do horário, mostram
que a execução perdida do dia acontece quando o Airflow volta. Os outros
quatro corrigi: o `baixar` passou a conferir que o arquivo foi publicado hoje
(`Last-Modified`), para uma execução antes das 06:30 não gravar a foto de
ontem como de hoje, e a conferir o cabeçalho antes de sobrescrever o CSV
guardado; a carga ignora linhas em branco e aponta a linha com número errado
de colunas; e a silver passou a tratar texto vazio como nulo também nas
colunas-chave, onde o `not_null` antes não pegava o vazio.

## Histórico do cadastro

A validade de cada versão começa no dia da foto, e não na hora em que o dbt
rodou, e a data da foto fica fora da comparação, senão toda operadora mudaria
todo dia. Na segunda foto já apareceu uma mudança real: a troca de
representante de uma operadora.

Mantive a validade como data, porque a fonte é diária, e aceitei o aviso do dbt
de que converte para data a hora em que uma operadora sai do cadastro.

## Dimensão de operadoras

A dimensão sai do snapshot, e não da foto do dia, para a gold saber qual versão
do cadastro valia em cada trimestre. O recorte fica em variáveis do projeto, e
deu as mesmas 258 operadoras do levantamento.

## Transformação disparada pela carga

A transformação é uma DAG separada, agendada pelo asset da bronze: roda quando
a carga termina com sucesso e nunca sobre carga pela metade. Descartei pôr o
dbt dentro da ingestão, porque com três fontes ele se repetiria em cada uma, e
um horário fixo, que rodaria sobre dado velho se a carga atrasasse.

## Contabilidade por trimestre

Cada trimestre é uma run, criada no 1º dia do trimestre seguinte, e um sensor
confere todo dia se a ANS já publicou o arquivo, que sai com 2 a 3 meses de
atraso; o histórico desde 2017 veio por backfill. Descartei uma DAG que
procurasse os trimestres faltantes, porque o reprocessamento ficaria por conta
do meu código, e não do Airflow.

O arquivo mudou de encoding, formato de data e colunas ao longo dos anos, então
a carga confere o cabeçalho pelo nome das colunas. O 2T2018 trouxe 155 mil
linhas só com separadores, que passavam na conferência e agora são descartadas.

Ao ativar a DAG, a run agendada e uma manual baixaram o mesmo trimestre ao
mesmo tempo, e uma apagou o arquivo da outra. Passei a usar um temporário por
execução e uma trava por trimestre no banco; sem ela, as duas cargas poderiam
duplicar o trimestre.

## Republicação

A ANS às vezes republica um trimestre corrigido com o mesmo nome de arquivo.
Uma DAG semanal compara a data de publicação de cada trimestre com a gravada
numa tabela de controle de cargas e recarrega só os que mudaram, uma task por
trimestre. A tabela de controle existe porque consultar a bronze inteira para
isso levava minutos.

## Valor do trimestre

Os saldos vêm acumulados no ano e, até 2021, sem saldo inicial, então o valor
do trimestre sai da diferença para o trimestre anterior do mesmo ano. O modelo
é incremental por ano, porque republicar um trimestre muda os seguintes, e um
teste confere a Unimed CNU contra os valores do levantamento.

Recalcular um ano leva uns 5 minutos no ambiente de testes (2 vCPUs), aceitável
para uma carga trimestral; o histórico inteiro, uns 10. Sem trimestre novo ou
republicado, o incremental não recalcula nada e o modelo roda em segundos. A
chave única ficou num índice do banco, e não num teste do dbt, que varreria
15,7 milhões de linhas a cada execução.

## Beneficiários

A ANS publica um arquivo único com a série mensal desde 2017 e o reescreve a
cada competência, sem guardar as anteriores. Escolhi guardar só o arquivo mais
recente, substituído inteiro a cada carga, em vez de acumular uma cópia por
competência: o CDC já está demonstrado no cadastro, e acumular só daria
resultado meses depois da entrega.

A DAG roda todo dia, mas só baixa quando a data de publicação muda; nos outros
dias as tasks ficam como skipped e o dbt não é disparado. Beneficiários do
trimestre são os do último mês dele, separados por cobertura, porque o custo
médico se divide pelos beneficiários médico-hospitalares.

## Plano de contas

O plano de contas virou um seed com vigência por conta, até o 3º nível; as
contas mais detalhadas se ligam pelos 3 primeiros dígitos. Seis contas surgem
nos dados ao longo do período (quatro em 2019, duas em 2022), e um teste
confere que toda conta lançada pertence a uma conta vigente no trimestre.
Descartei uma lista sem datas, que não pegaria conta usada fora do período.

O Cosmos prendeu esse teste, que lê o seed e a contabilidade, à task do seed,
e ele rodou antes de a contabilidade terminar de atualizar. Passei a separar
testes com mais de um modelo em task própria, que só roda depois de todos os
modelos que eles leem.

## Tabelas da bronze na subida

O code review mostrou que, num clone do zero, a carga do cadastro disparava o
dbt antes de existir a tabela dos beneficiários, e a transformação falhava todo
dia até a outra ingestão rodar. Passei a criar as tabelas da bronze num script
do banco, na primeira subida, e as DAGs só gravam nelas. Descartei documentar
uma ordem de primeiro uso, que dependeria de quem sobe o projeto seguir à
risca, e fazer o dbt esperar as três fontes, que a contabilidade trimestral
travaria.

Um segundo code review mostrou que esse script só roda com o volume vazio: um
banco que já tinha dados não recebia as tabelas novas (canceladas, registro de
execuções). Passei a aplicar o mesmo DDL idempotente num serviço que roda a
cada subida, antes do Airflow.

## Teste do zero

Subi um clone novo seguindo só o README, e a gold ficou vazia com todas as
execuções verdes. O cadastro chegou primeiro e disparou o dbt, a tabela de
valores por trimestre nasceu sem linhas, e o incremental, que buscava cargas
mais novas que a última gravada, comparava com nulo e nunca achava nada. Passei
a comparar a carga de cada trimestre, o que também pega a que começou antes de
outra e terminou depois, e criei um teste que reprova se um trimestre carregado
não chegar à gold.

O mesmo teste mostrou que o README não dizia para ativar as DAGs. Mantive as
DAGs pausadas na criação e documentei o comando, em vez de ativá-las sozinhas,
para subir a pilha não começar a baixar dados sem quem sobe pedir.

Repeti o teste em outra arquitetura (x86_64; a primeira era ARM64), e a
primeira subida falhou: o healthcheck do Postgres aprovou o servidor temporário
que a imagem usa para criar o banco, e o serviço seguinte encontrou a conexão
recusada. Era uma condição de corrida, que não tinha aparecido no primeiro
ambiente. Passei a checar pela rede, onde só o servidor definitivo atende, e
refiz a subida do zero com a carga completa.

## Camada final

A gold é uma tabela por operadora e trimestre com as métricas já calculadas
(receita, custo assistencial, sinistralidade e valores por beneficiário
médico-hospitalar por mês), ligada à dimensão de operadoras. Descartei uma
estrela com o fato por conta contábil, que deixaria o cálculo para o
relatório; o detalhe por conta continua na silver.

Cada trimestre aponta para a versão do cadastro vigente no fim dele. Como a
ANS não guarda fotos antigas, o histórico só começa na primeira foto que
guardei, e os trimestres anteriores usam a primeira versão conhecida; daqui
para frente, uma mudança no cadastro já separa os trimestres.

A sinistralidade sai por trimestre e nos últimos 12 meses, que não oscila com
a sazonalidade e é a usada para comparar operadoras.

## Porta de qualidade

Dado real traz valores atípicos, então nem todo teste pode bloquear: se
bloqueasse, a gold nunca seria publicada. Separei dois níveis. Testes
estruturais (chave única, não nulo, relacionamento, plano de contas,
conferência da CNU) reprovam e o Cosmos não publica o que vem depois; regras
de negócio (receita ou custo não positivo, sinistralidade fora de 20% a 150%,
variação da receita por beneficiário acima de 50%, conta que não fecha) só
marcam a linha da gold e entram numa tabela de inconsistências, com um aviso
no resultado do dbt. Descartei tirar as linhas marcadas da gold, que sumiria
com operadoras do comparativo sem ninguém ver.

As regras ficam definidas uma vez, em colunas da gold, e a tabela de
inconsistências só as detalha. O fechamento com as contas filhas confere só
a 311 e a 41, as contas publicadas: a árvore inteira abaixo delas tem 5,7
milhões de linhas, e conferi-la a cada execução pesaria mais que o resto da
transformação. Num clone sem o histórico da contabilidade, as conferências
da CNU avisam em vez de reprovar, e continuam reprovando quando o dado existe
e está errado.

## Operadoras canceladas

Só com o cadastro de ativas, a gold comparava apenas as Unimed ativas hoje,
e 330 operadoras com contabilidade apareciam como sem cadastro. Passei a
ingerir a lista de canceladas da ANS, que traz a data e o motivo do
descredenciamento, num ramo próprio da DAG do cadastro: uma falha nele não
impede a foto das ativas, que não pode ser refeita em outro dia.

Na dimensão, transformei as datas de registro e de descredenciamento em
eventos e cada evento abre um período com a situação (ativa ou cancelada).
Assim a validade da situação é sempre uma data de negócio da ANS, e uma
operadora que apareça nas duas listas gera o mesmo evento duas vezes, sem
períodos sobrepostos. Cruzei esses períodos com o histórico do snapshot, em vez
de usar só os atributos mais recentes, para não perder o CDC na gold.
Descartei uma dimensão separada para as canceladas, que obrigaria o fato e quem
consulta a escolher entre duas tabelas para a mesma operadora.

Entraram 107 Unimed canceladas, e as operadoras sem cadastro caíram de 330 para
9. Criei a regra de contabilidade publicada depois do descredenciamento, que
não marcou nenhum caso. A regra de trimestre sem beneficiários passou de 3 para
65 linhas: 25 das 27 operadoras são canceladas que seguiram entregando
contabilidade nos últimos trimestres sem informar beneficiários.

## Frescor das fontes e documentação

O `dbt source freshness` roda antes dos modelos e o `dbt docs generate` depois
de todos, em BashOperator ligado às pontas do grafo do Cosmos, porque não são
modelos. A freshness pode falhar, com a task vermelha e o resultado em
`target/sources.json`, sem bloquear a transformação: os primeiros modelos rodam
mesmo assim, para uma fonte atrasada (a contabilidade é trimestral) não deixar
a gold velha quando outra fonte trouxe dado novo. Descartei engolir o erro, que
esconderia a falha, e bloquear a transformação. A documentação só é gerada se
todos os testes passarem.

## Falhas, novas tentativas e idempotência

Sem serviço externo de alerta, os callbacks de falha e de nova tentativa gravam
cada ocorrência em `meta.execucoes`, no DW, com a task, a tentativa e o erro,
para consultar por SQL junto com os dados. Descartei deixar só no log do
Airflow, que obriga a abrir task por task. As ingestões tentam de novo três
vezes com espera que dobra (5, 10 e 20 minutos) e têm limite de 30 minutos por
task, para um download travado não segurar o worker. Para testar, tirei a ANS
do alcance do worker durante uma execução: a primeira tentativa falhou, ficou
registrada em `meta.execucoes`, e a seguinte se recuperou sozinha depois que
devolvi o acesso.

A transformação passou a aceitar uma execução por vez: quando o cadastro e as
canceladas terminaram juntos, duas execuções do dbt rodaram ao mesmo tempo
sobre as mesmas tabelas.

Para provar a idempotência sem depender de conferência manual, os testes
carregam cada fonte duas vezes num banco descartável e comparam a contagem e um
hash das linhas. Desligando o `DELETE` do cadastro e o `TRUNCATE` dos
beneficiários, os testes falharam, que é o que mostra que eles pegam
duplicação.
