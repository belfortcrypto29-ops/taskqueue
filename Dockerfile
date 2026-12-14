FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY api.py queue_service.py worker.py ./
RUN useradd --uid 10001 --create-home app && mkdir /data && chown app:app /data
USER app
ENV QUEUE_DB=/data/jobs.db
CMD ["uvicorn", "api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
