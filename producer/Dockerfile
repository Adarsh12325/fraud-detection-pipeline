FROM python:3.10-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/ .
COPY schemas/ schemas/
CMD ["python", "producer.py"]
