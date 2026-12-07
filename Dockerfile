FROM ubuntu:24.04
WORKDIR /app
ENV PATH="/opt/sentinel-venv/bin:$PATH" \
    SENTINEL_DB=/data/sentinel.db
COPY requirements.txt .
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && apt-get install -y --no-install-recommends ca-certificates python3 python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/sentinel-venv \
    && pip install --no-cache-dir -r requirements.txt \
    && useradd --uid 1000 --user-group --no-create-home sentinel \
    && install -d -o sentinel -g sentinel /data
COPY --chown=sentinel:sentinel sentinel ./sentinel
USER sentinel
EXPOSE 3000
CMD ["uvicorn", "sentinel.app:app", "--host", "0.0.0.0", "--port", "3000", "--no-access-log"]
