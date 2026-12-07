FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY mongo_writer.py .

# No root needed: the service only talks to Kafka and MongoDB over the network
USER nobody
EXPOSE 8000
CMD ["python", "-u", "mongo_writer.py"]
