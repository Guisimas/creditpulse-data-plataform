# Imagem de operação: serviços `monitor-slot` (fase 2) e `monitor-saude` (fase 5) da stack.
# Construída a partir da raiz do repositório (docker compose build monitor-slot).
# Credenciais chegam só em tempo de execução, por variáveis do compose; nada sensível na imagem.
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1

# Máquinas atrás de inspeção TLS põem a CA pública em docker/ca-extra/*.crt (ignorada pelo Git).
COPY docker/ca-extra/ /tmp/ca-extra/
RUN if ls /tmp/ca-extra/*.crt > /dev/null 2>&1; then \
        cat /tmp/ca-extra/*.crt >> /etc/ssl/certs/ca-certificates.crt; \
    fi; rm -rf /tmp/ca-extra
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --no-install-project

COPY db ./db
COPY connect ./connect
COPY flink/*.py ./flink/
COPY observability/__init__.py ./observability/
COPY observability/monitor ./observability/monitor

RUN useradd --create-home --uid 10001 operador
USER operador

EXPOSE 9405 9407
ENTRYPOINT ["python", "-m", "connect.monitor_slot"]
