FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY run_integration.py .
COPY tests ./tests
COPY results/.gitkeep ./results/.gitkeep

CMD ["python", "-u", "run_integration.py"]
