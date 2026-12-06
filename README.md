# pipeline-ans-saude

Pipeline de dados sobre os dados abertos da ANS (Agência Nacional de Saúde
Suplementar), orquestrado com Apache Airflow e transformado com dbt.

> Em construção. Documentação completa (problema, arquitetura, decisões) a
> caminho.

## Como subir do zero

### Pré-requisitos

- Docker Engine com Docker Compose **2.24 ou mais recente**
  (`docker compose version`).
- Pelo menos 4 GB de memória para o Docker (8 GB recomendado).
- Linux, WSL 2 ou macOS.

### Subir

```bash
git clone https://github.com/crystyanalencar/pipeline-ans-saude.git
cd pipeline-ans-saude
docker compose up -d
```

Na primeira vez o `airflow-init` constrói a imagem própria
(`docker/Dockerfile`), cria o banco de metadados e o usuário da interface.
Aguarde os serviços ficarem `healthy` (`docker compose ps`).

- Airflow: <http://localhost:8080>, usuário `airflow`, senha `airflow`.
- Banco de dados do projeto (Postgres): `localhost:5433`, banco `ans`,
  usuário `ans`, senha `ans`.

São credenciais de desenvolvimento local, com valores padrão no próprio
`docker-compose.yaml`.

### Configuração opcional (`.env`)

Sem `.env` o projeto sobe com os padrões. Para personalizar:

```bash
cp .env.example .env
```

- `AIRFLOW_UID`: no Linux/WSL, use o seu usuário (`id -u`), para que os
  arquivos criados pelo Airflow (logs) não fiquem com outro dono.
- `FERNET_KEY`: chave que criptografa senhas de conexões no banco do Airflow.
  Para gerar: `openssl rand -base64 32 | tr '+/' '-_'`.
- `DW_USER` / `DW_PASSWORD`: credenciais do banco do projeto.

### Depois de mudar o `docker/Dockerfile`

```bash
docker compose up -d --build
```

Só o `airflow-init` constrói a imagem; os demais serviços do Airflow usam a
mesma imagem.

### Parar

```bash
docker compose down
```

Não use `docker compose down -v`: o `-v` apaga os volumes, com os dados dos
bancos.
