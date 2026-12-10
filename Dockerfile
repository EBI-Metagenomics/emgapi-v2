ARG RELEASE_TARGET=ci

FROM ubuntu:noble AS base
LABEL authors="sandyr"

ENV DEBIAN_FRONTEND="noninteractive" TZ="Etc/UTC"
RUN apt -y update && \
    apt install -y software-properties-common && \
    add-apt-repository ppa:deadsnakes/ppa && \
    apt -y upgrade && \
    apt -y install \
        libpq-dev \
        python3.12-dev \
        python3.12-venv \
        gcc \
        python-is-python3 \
        tzdata \
        git \
        build-essential \
        python3-pip \
        python3-setuptools \
        python3-wheel

WORKDIR /app
COPY requirements.txt requirements-common.txt ./
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN pip install --upgrade pip setuptools wheel

FROM base AS web_base
RUN pip install --use-pep517 --upgrade -r requirements.txt

FROM python:3.11-slim AS genome_search_os_base
ENV DEBIAN_FRONTEND="noninteractive" TZ="Etc/UTC"
RUN apt-get update && \
    apt-get install -y \
        libpq-dev \
        gcc \
        git \
        build-essential \
        tzdata && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-common.txt requirements-sourmash.txt requirements-genome-search-worker.txt ./
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN pip install --upgrade pip setuptools wheel

FROM genome_search_os_base AS genome_search_base
RUN pip install --use-pep517 --upgrade -r requirements-genome-search-worker.txt
RUN pip --no-input uninstall pydantic; pip --no-input install pydantic==2.10.6
RUN pip install --upgrade --force-reinstall "setuptools<81"
RUN python -c "from importlib.metadata import version; print(version('sourmash'))"

FROM web_base AS django
COPY requirements* .
RUN pip install --ignore-installed --use-pep517 -r requirements-dev.txt
RUN pip install --ignore-installed --use-pep517 -r requirements-tools.txt
RUN pip --no-input uninstall pydantic; pip --no-input install pydantic==2.10.6
#TODO: remove the above once https://github.com/eadwinCode/django-ninja-jwt/pull/151
COPY . .
RUN python manage.py collectstatic --noinput

FROM genome_search_base AS genome_search_worker
ARG LEXICMAP_VERSION=0.9.0
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY utils/install_lexicmap.sh /tmp/install-lexicmap.sh
RUN LEXICMAP_VERSION=${LEXICMAP_VERSION} sh /tmp/install-lexicmap.sh && rm /tmp/install-lexicmap.sh
COPY . .

FROM django AS agent

RUN pip install --use-pep517 -r requirements-sourmash.txt

RUN groupadd -r slurm
RUN useradd -rm -d /home/slurm -s /bin/bash -g slurm -G sudo -u 999 slurm
RUN mkdir -p /home/slurm && chown -R slurm:slurm /home/slurm
RUN groupadd -r -g 555 munge
RUN useradd -rms /bin/bash -g munge -u 555 munge

RUN apt -y update && apt -y upgrade
RUN apt-get install -y \
    curl \
    libmunge-dev \
    munge \
    gosu \
    netcat-traditional \
    libcurl4-openssl-dev \
    libhttp-parser-dev \
    libjson-c-dev \
    libyaml-dev \
    libjwt-dev \
    libmariadb-dev \
    libmariadb-dev-compat \
    lua5.4 \
    dbus \
    cron \
    sudo \
    cpio

RUN curl -sL https://download.schedmd.com/slurm/slurm-24.11.6.tar.bz2 | tar -xj
RUN cd slurm-24.11.6 && \
    ./configure --sysconfdir=/etc/slurm && \
    make install -j16

COPY slurm-dev-environment/configs/slurm.conf /etc/slurm/slurm.conf
RUN chown -R slurm:slurm /etc/slurm/
RUN mkdir -p /run/munge && chown -R munge /run/munge
COPY slurm-dev-environment/entrypoints/submitter-entrypoint.sh /usr/local/bin/submitter-entrypoint.sh
RUN chmod +x /usr/local/bin/submitter-entrypoint.sh
COPY slurm-dev-environment/entrypoints/prefect-slurm-entrypoint.sh /usr/local/bin/prefect-slurm-entrypoint.sh
RUN chmod +x /usr/local/bin/prefect-slurm-entrypoint.sh

ENV TZ="Etc/UTC"

ENTRYPOINT ["/usr/local/bin/submitter-entrypoint.sh", "python", "manage.py"]

FROM python:3.12 AS ci
WORKDIR /app
COPY requirements* .
RUN pip install --ignore-installed --use-pep517 -r requirements-workflows.txt
RUN python -c "from importlib.metadata import version; print(version('sourmash'))"
RUN pip install --ignore-installed --use-pep517 -r requirements-dev.txt
RUN pip install --ignore-installed --use-pep517 -r requirements-tools.txt
RUN pip --no-input uninstall pydantic; pip --no-input install pydantic==2.10.6
#TODO: remove the above once https://github.com/eadwinCode/django-ninja-jwt/pull/151
COPY . .
RUN python manage.py collectstatic --noinput

# Clippy selects a build stage through build_args.
FROM ${RELEASE_TARGET} AS release
