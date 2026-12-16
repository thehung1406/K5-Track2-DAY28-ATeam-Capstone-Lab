FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app
COPY gateway/research-agent/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY . /app
CMD ["uvicorn", "research_agent.app:app", "--host", "0.0.0.0", "--port", "8000"]
