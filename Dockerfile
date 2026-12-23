FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .
COPY default.json .
COPY output.json .
COPY dispute_verification.py .

CMD ["python", "main.py"]
