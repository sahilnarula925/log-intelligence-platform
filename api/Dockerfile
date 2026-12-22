FROM python:3.11-slim

WORKDIR /app

COPY api/requirements.txt ./requirements.txt

# PyStemmer (fastembed dep) compiles from source on aarch64; use CPU-only torch.
RUN apt-get update && apt-get install -y --no-install-recommends gcc g++ \
    && pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
    && pip install --no-cache-dir -r requirements.txt \
    && apt-get purge -y gcc g++ \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

COPY shared ./shared
COPY api ./api
COPY benchmark.py ./benchmark.py

ENV PYTHONPATH=/app
EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn api.main:app --host \"${API_HOST:-0.0.0.0}\" --port \"${API_PORT:-8000}\""]
