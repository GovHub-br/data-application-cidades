# Imagem do Airflow do projeto. A CI publica em
# ghcr.io/govhub-br/data-application-cidades-airflow, que a VM e o k8s usam.
# O contexto de build é só o lock (ver .dockerignore na raiz).
FROM apache/airflow:3.3.2-python3.11

USER root
# A base já traz curl, git e as libs de runtime (libpq, libodbc, libmariadb). Sem
# compilador: um pacote do lock sem wheel faz o build falhar em vez de compilar.
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         vim \
         # unzip: fallback do scripts/sftp_para_lake.py para .zip que o zipfile não abre.
         unzip \
         # mdbtools: binário do sistema (não é lib Python) que o raw_para_staging.py usa
         # para ler os .mdb/.accdb do lake — sem ele a conversão dessa família falha em
         # bloco no mdb_disponivel().
         mdbtools \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf \
    /var/lib/apt/lists/* \
    /tmp/* \
    /var/tmp/* \
    /usr/share/man \
    /usr/share/doc \
    /usr/share/doc-base \
  && sed -i 's/^# en_US.UTF-8 UTF-8$/en_US.UTF-8 UTF-8/g' /etc/locale.gen \
  && sed -i 's/^# pt_BR.UTF-8 UTF-8$/pt_BR.UTF-8 UTF-8/g' /etc/locale.gen \
  && locale-gen en_US.UTF-8 pt_BR.UTF-8 \
  && update-locale LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8

USER airflow
WORKDIR ${AIRFLOW_HOME}

# Para rodar o airflow só precisamos instalar as dependências visto que o código
# sempre será sincronizado via git sync ou via volumes localmente.
#
# Instala o LOCK, não o grupo runtime do pyproject.toml: o lock é resolvido de uma vez contra
# esta imagem base por infra/docker/airflow/compile-lock.sh. Instalar o
# grupo runtime solto rebaixava pacotes da base para caber o
# openmetadata-ingestion. O uv já vem na imagem oficial e instala no mesmo
# VIRTUAL_ENV (/home/airflow/.local) em que o pip instalava.
COPY infra/docker/airflow/requirements.lock.txt ./requirements.lock.txt
# As duas checagens depois do install fazem o build reprovar em vez de gerar uma
# imagem quebrada: o pip rebaixava o Airflow em silêncio quando a imagem base
# mudava de versão (AIRFLOW_VERSION vem da imagem oficial), e só avisava, sem
# falhar, quando deixava pacotes da base incompatíveis.
RUN uv pip install --no-cache -r requirements.lock.txt \
  && python -c "import airflow, os, sys; esperado = os.environ['AIRFLOW_VERSION']; print(f'Airflow {airflow.__version__} (base {esperado})'); sys.exit(airflow.__version__ != esperado)" \
  && uv pip check \
  && rm -f requirements.lock.txt
