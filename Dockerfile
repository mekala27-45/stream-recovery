FROM python:3.12-slim

WORKDIR /app
COPY stream_recovery/ ./stream_recovery/

CMD ["python", "-m", "stream_recovery.benchmark"]
