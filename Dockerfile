FROM python:3.12-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY . .

# Default command (overridden in docker-compose for consumer)
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
