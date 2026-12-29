FROM python:3.13-slim@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg tesseract-ocr tesseract-ocr-por && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY anime_organizer/ ./anime_organizer/
USER 568:568
EXPOSE 8000
ENTRYPOINT ["uvicorn", "anime_organizer.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
