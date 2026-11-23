FROM python:3.11-slim

WORKDIR /app

# Install system dependencies required for building/running
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install python dependencies
COPY pyproject.toml .
RUN pip install --no-cache-dir .

# Copy application files
COPY . .

CMD ["python", "main.py"]

