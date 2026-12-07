# Infra

Arquivos de execucao local do projeto.

## Compose

Use os atalhos da raiz:

```bash
make compose-config
make up
make logs-airflow
make down
make down-volumes   # também apaga os volumes (bancos locais, lake_tmp)
```

Ou chame o Compose diretamente, a partir da raiz do repositorio:

```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

O `--env-file .env` e necessario: o Compose carrega o `.env` do diretorio do
arquivo de compose (aqui, `infra/`), e o `.env` do projeto fica na raiz. Sem
ele, variaveis como `AIRFLOW_HOME` chegam vazias e os volumes sao montados em
caminhos errados. Os alvos do Makefile ja passam a flag.

O `name: data-application-cidades` no compose fixa o nome do projeto. Sem ele o
Compose usaria o nome do diretorio (`infra`) e criaria containers e volumes
separados dos que ja existem.

### Superset e Jupyter

O Superset sobe no `make up`; o Jupyter, com `make up SERVICES=`. Como o
Postgres local, os dois so escutam em `127.0.0.1`. O Superset exige
`SUPERSET_SECRET_KEY` e `SUPERSET_ADMIN_PASSWORD` no `.env` (login `admin`).
Os dashboards e as conexões ficam num SQLite dentro do container, sem volume:
somem quando o container é recriado. Exporte antes o que quiser manter. O
Jupyter gera um token a cada subida: a URL com ele aparece em
`docker compose logs jupyter`.

## Airflow 3

A UI e a API locais nao pedem login: o SimpleAuthManager roda com
`simple_auth_manager_all_admins`, e a porta 8080 so e publicada em
`127.0.0.1`. O healthcheck fica em `/api/v2/monitor/health`.

Quem ja tinha o ambiente em Airflow 2.8.1: o primeiro `make up` migra o banco
de metadados do volume `postgres-db` para o schema do 3.x, e essa migracao nao
volta. Para ter um ambiente limpo, `make down` e apague o volume antes.

A imagem local e buildada do `infra/docker/airflow/Dockerfile`. A CI builda o
mesmo Dockerfile e, a cada merge na main, publica
`ghcr.io/govhub-br/data-application-cidades-airflow` com a tag do commit e a
`latest`. E essa a imagem das VMs e do Kubernetes.

A configuracao do Airflow que e igual em todos os ambientes (timezone,
timeouts, temporarios do lake...) fica em `infra/airflow/comum.env`. O compose
local e o da VM leem o arquivo com `env_file`, e o Kubernetes, como o ConfigMap
`cidades-airflow-comum`. Cada ambiente define so o que e dele: segredos,
caminhos e o nome da instancia.

### Variables, Connections e Pools

A cada `make up`, o servico `airflow-init` importa os JSONs de
`infra/airflow/bootstrap/` antes de o `airflow` subir. Os arquivos com
credencial (`variables.json`, `connections.json`) ficam fora do git: copie dos
`*.example.json` e preencha. `make airflow-bootstrap` reaplica sem reiniciar.
Detalhes em [airflow/bootstrap/README.md](airflow/bootstrap/README.md).

## Layout

```text
infra/
├── airflow/              # airflow.cfg local e comum.env (envs de todos os ambientes)
├── docker/
│   ├── airflow/          # imagem principal do Airflow
│   ├── superset/         # imagem do Superset com drivers do PostgreSQL
│   └── postgres/         # scripts de init do Postgres
├── env/                  # exemplos de variaveis de ambiente
├── playbooks/            # Ansible: uma VM por ferramenta (producao)
│   ├── rustfs/           # RustFS, o object storage S3 do lake
│   ├── postgres/         # PostgreSQL + pg_duckdb (data warehouse)
│   ├── openmetadata/     # OpenMetadata (catalogo de dados)
│   └── airflow/          # Airflow via Docker Compose
├── k8s/                  # a mesma infra em Kubernetes (Helm + CloudNativePG)
└── docker-compose.yml
```

## Playbooks (producao)

`infra/playbooks/` sobe a infra de producao em quatro VMs Debian 12, uma por
ferramenta, via Ansible. Nao faz parte do Compose local. Rode na ordem abaixo,
sempre da mesma maquina: cada playbook le as senhas que o anterior gravou em
`~/.clusterlab/credentials/`.

1. `rustfs/`: instala o RustFS.
2. No RustFS, crie o bucket `data-lake-mcid` e o usuario `app-cidades` (ver
   `postgres/README.md`, "Como rodar").
3. `postgres/`: instala o Postgres + pg_duckdb e liga o pg_duckdb ao lake.
4. `openmetadata/`: instala o catalogo, com o banco na VM do Postgres.
5. `airflow/`: instala o Airflow apontando para o Postgres, o lake e o
   OpenMetadata (este ultimo e opcional).

| Pasta | O que instala |
| --- | --- |
| `rustfs/` | RustFS, storage de objetos compativel com S3 (o data lake) |
| `postgres/` | PostgreSQL 15 + pg_duckdb, ja com o secret S3 do lake (`read_parquet('s3://...')`) |
| `openmetadata/` | OpenMetadata 2.0.7 + Elasticsearch, com Docker Compose; a ingestao roda no Airflow |
| `airflow/` | Airflow 3 com Docker Compose, com a imagem publicada pela CI |

Os quatro playbooks dividem o `inventory.yaml`, o `group_vars/` (com o
`all.yaml`, comum a todas as VMs) e as roles `docker` e `ufw`. Rode sempre de
dentro de `infra/playbooks/`, onde esta o `ansible.cfg`:

```bash
cd infra/playbooks
ansible-playbook rustfs/install-rustfs.yaml
```

## Kubernetes (producao, alternativa as VMs)

`infra/k8s/` sobe a mesma infra num cluster Kubernetes, no namespace `cidades`:
RustFS pelo chart oficial, Postgres + pg_duckdb pelo operator CloudNativePG
(com imagem propria, `infra/k8s/postgres/Dockerfile`), OpenMetadata e Airflow
pelos charts oficiais. Os Secrets saem de `infra/k8s/criar-secrets.sh`. Passo a passo em
`infra/k8s/README.md`.
