FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT_RANGE=19000-19003 \
    BIND_HOST=127.0.0.1

WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# --loop asyncio is the default; a single uvicorn worker keeps the in-memory
# port pool and job state machine coherent.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
