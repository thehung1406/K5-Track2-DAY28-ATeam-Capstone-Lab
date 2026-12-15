FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app
COPY gateway/research-agent/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY . /app
COPY shared /app/shared
COPY gateway /app/gateway
COPY research_agent /app/research_agent
CMD ["uvicorn", "research_agent.app:app", "--host", "0.0.0.0", "--port", "8000"]
