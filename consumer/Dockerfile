FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .

# Exec form: python runs as PID 1 and receives SIGTERM directly
CMD ["python", "consumer.py"]
