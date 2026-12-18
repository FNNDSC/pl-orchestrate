FROM docker.io/python:3.12.1-slim-bookworm

LABEL org.opencontainers.image.title="Resilient pipeline orchestrator" \
      org.opencontainers.image.description="Runs, monitors, retries and caches CUBE pipelines per CSV row"

ARG SRCDIR=/usr/local/src/pl-orchestrate
WORKDIR ${SRCDIR}

COPY requirements.txt .
RUN --mount=type=cache,sharing=private,target=/root/.cache/pip pip install -r requirements.txt

COPY . .
ARG extras_require=none
RUN pip install ".[${extras_require}]" \
    && cd / && rm -rf ${SRCDIR}
WORKDIR /

CMD ["orchestrate"]
