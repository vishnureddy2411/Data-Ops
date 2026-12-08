ARG BASE
FROM ${BASE}
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && rm -f /usr/local/bin/gosu \
    && rm -rf /var/lib/apt/lists/*
USER postgres
