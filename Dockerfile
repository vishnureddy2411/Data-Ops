FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home sentinel
COPY --chown=sentinel:sentinel sentinel ./sentinel
RUN mkdir /data && chown sentinel:sentinel /data
USER sentinel
ENV SENTINEL_DB=/data/sentinel.db
EXPOSE 3000
CMD ["uvicorn", "sentinel.app:app", "--host", "0.0.0.0", "--port", "3000", "--no-access-log"]
