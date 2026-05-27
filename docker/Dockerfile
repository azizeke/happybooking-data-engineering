# ================================================
# Docker Stream Simulator
# ================================================

FROM python:3.11-slim

WORKDIR /app

# Gerekli kütüphaneleri kur
RUN pip install pandas azure-eventhub

# Stream producer dosyasını kopyala
COPY stream_producer.py .

# Çalıştır
CMD ["python", "stream_producer.py"]