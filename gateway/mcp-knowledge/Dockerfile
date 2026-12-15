FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app
COPY gateway/mcp-knowledge/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY . /app
COPY shared /app/shared
COPY gateway /app/gateway
CMD ["python", "gateway/mcp-knowledge/server.py"]
