"""Optional external embeddings for tenant-scoped recovery search."""

import math
import os

from .collector import request_json


def configuration():
    return os.getenv("SENTINEL_EMBEDDING_KEY"), os.getenv("SENTINEL_EMBEDDING_MODEL")


def embed(texts, key, model):
    endpoint = os.getenv("SENTINEL_EMBEDDING_URL", "https://api.openai.com/v1/embeddings")
    body = request_json(endpoint, key, {"input": texts, "model": model})
    items = sorted(body["data"], key=lambda item: item["index"])
    if [item["index"] for item in items] != list(range(len(texts))):
        raise ValueError("Embedding response indices do not match the input")
    vectors = []
    dimensions = None
    for item in items:
        vector = [float(value) for value in item["embedding"]]
        if not vector or len(vector) > 4096 or (dimensions and len(vector) != dimensions):
            raise ValueError("Unexpected embedding dimensions")
        norm = math.hypot(*vector)
        if not math.isfinite(norm) or norm == 0:
            raise ValueError("Embedding contains unusable values")
        vectors.append([value / norm for value in vector])
        dimensions = len(vector)
    return vectors
