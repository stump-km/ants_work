FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AGENT_RELAY_DB=/app/data/relay.db

WORKDIR /app
COPY pyproject.toml README.md ./
COPY agent_relay ./agent_relay
RUN pip install --no-cache-dir . \
    && mkdir -p /app/data \
    && useradd --create-home --uid 10001 relay \
    && chown -R relay:relay /app/data

USER relay
EXPOSE 8787 8788
ENTRYPOINT ["agent-relay"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8787"]
