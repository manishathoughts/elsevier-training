FROM python:3.11-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/ ./src/

# Create necessary directories
RUN mkdir -p /app/data /app/logs /app/db

# Set Python path
ENV PYTHONPATH=/app/src

# Default command (can be overridden)
CMD ["python", "-c", "print('FinServe Kafka Pipeline Ready'); import time; time.sleep(3600)"]