# Stage 1: the static datasets are packaged INSIDE this image and replayed
# as a real-time WebSocket stream (see server.py).
FROM python:3.12-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/server.py .
COPY data/ /data/
ENV DATA_DIR=/data STATE_DIR=/state PYTHONUNBUFFERED=1
EXPOSE 8765
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=10 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8765/health', timeout=2)"
CMD ["python", "server.py"]
