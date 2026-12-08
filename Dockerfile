FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    BOT_DATA_DIR=/data

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY bot.py ./
COPY catalog.py ./
COPY storage.py ./
COPY catalog.json ./
COPY web ./web

RUN useradd --system --uid 10001 --no-create-home bot \
    && mkdir -p /data \
    && chown bot:bot /data

USER bot
VOLUME ["/data"]

CMD ["python", "bot.py"]
