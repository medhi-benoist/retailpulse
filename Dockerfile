FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer.py consumer.py collector.py order_simulator.py reference_loader.py event.json ./

CMD ["python", "--version"]
