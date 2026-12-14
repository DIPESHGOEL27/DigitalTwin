FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

COPY --from=ghcr.io/astral-sh/uv:0.6.14 /uv /uvx /bin/

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src/ src/
COPY scenarios/ scenarios/
COPY fixtures/ fixtures/
COPY ml/models/ ml/models/
COPY docs/phases/ docs/phases/
COPY web/ web/
COPY tools/run_server.py tools/run_server.py

RUN uv sync --frozen --no-dev

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz')"

CMD ["uv", "run", "--no-dev", "python", "tools/run_server.py", "--host", "0.0.0.0", "--port", "8000"]
