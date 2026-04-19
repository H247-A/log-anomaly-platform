FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY alerter.py .

EXPOSE 8001
CMD ["python", "-u", "alerter.py"]
