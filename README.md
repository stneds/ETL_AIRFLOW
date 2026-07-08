# Airflow Users ETL Pipeline

Projeto de estudo com Apache Airflow usando Docker Compose para executar uma DAG de ETL que lê dados de um arquivo CSV e grava em um banco PostgreSQL separado do banco interno do Airflow.

## Visão Geral

A DAG `users_etl_pipeline` executa o seguinte fluxo:

```text
start -> setup_database -> extract -> transform -> load -> end
```

Etapas:

- `setup_database`: cria a tabela `users` no PostgreSQL de ETL.
- `extract`: lê o arquivo `dags/users.csv`.
- `transform`: repassa os dados extraídos para a próxima etapa.
- `load`: insere ou atualiza os registros na tabela `users`.

## Tecnologias

- Apache Airflow
- Docker Compose
- PostgreSQL
- Python
- Pandas
- psycopg2

## Estrutura

```text
.
├── dags/
│   ├── firs-test-dag.py
│   └── users.csv
├── config/
├── logs/
├── plugins/
├── docker-compose.yaml
└── README.md
```

## Bancos de Dados

O projeto usa dois bancos PostgreSQL:

| Serviço | Uso | Host no Docker | Porta no Windows | Banco | Usuário |
| --- | --- | --- | --- | --- | --- |
| `postgres` | Metadados internos do Airflow | `postgres` | não exposta | `airflow` | `airflow` |
| `etl-postgres` | Dados carregados pela DAG | `etl-postgres` | `5433` | `etl_data` | `etl_user` |

O banco `etl-postgres` é separado do banco interno do Airflow para manter os dados do ETL isolados dos metadados da ferramenta.

## Como Executar

Suba os containers:

```powershell
docker compose up -d
```

Acesse o Airflow:

```text
http://localhost:8080
```

Credenciais padrão:

```text
Usuário: airflow
Senha: airflow
```

Na tela de DAGs, procure por:

```text
users_etl_pipeline
```

Ative a DAG e execute manualmente pelo botão de trigger.

## Conectar no Banco ETL pelo DBeaver

Crie uma nova conexão PostgreSQL no DBeaver com:

```text
Host: localhost
Porta: 5433
Database: etl_data
Usuário: etl_user
Senha: etl_password
```

Após executar a DAG, a tabela estará em:

```text
etl_data > Schemas > public > Tables > users
```

Consulta de teste:

```sql
SELECT *
FROM users;
```

## Arquivo de Entrada

A DAG espera encontrar o CSV em:

```text
dags/users.csv
```

O arquivo deve conter as colunas:

```text
id, first_name, last_name, email, gender, ip_address
```

## Parar os Containers

Para parar os serviços:

```powershell
docker compose down
```

Para apagar também os volumes dos bancos:

```powershell
docker compose down -v
```

Use `-v` apenas quando quiser remover os dados salvos nos bancos.

## Observações

- O banco `etl-postgres` é o banco correto para validar os dados carregados pela DAG.
- O banco `postgres` é usado pelo próprio Airflow e não deve ser usado para armazenar os dados do ETL.
- O arquivo da DAG está em `dags/firs-test-dag.py`.
