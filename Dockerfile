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
    && python -m pip uninstall -y pip \
    && install -d -o 1000 -g 1000 /data
COPY --chown=1000:1000 sentinel ./sentinel
USER 1000:1000
EXPOSE 3000
CMD ["uvicorn", "sentinel.app:app", "--host", "0.0.0.0", "--port", "3000", "--no-access-log"]
