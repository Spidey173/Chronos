FROM python:3.11-slim

WORKDIR /app

# Install system dependencies required for building/running
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy package metadata and source required by setuptools before installing
COPY pyproject.toml README.md main.py ./
COPY src/ ./src/
RUN pip install --no-cache-dir .

# Copy remaining project files (SQL, raw/demo data, docs, tests)
COPY . .

CMD ["python", "main.py"]
