FROM python:3.11-slim

WORKDIR /app

COPY consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas/ ./schemas/
COPY consumer/consume_and_aggregate.py .
COPY consumer/alerting.py .

CMD ["python", "consume_and_aggregate.py"]
