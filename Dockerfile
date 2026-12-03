FROM python:3.11-slim-bookworm
WORKDIR /warehouse
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY schemas schemas
COPY migrations migrations
COPY demo demo
COPY tests tests
CMD ["python", "-m", "app.worker"]
