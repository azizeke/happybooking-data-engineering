# ================================================
# Docker Stream Producer
# hotel_raw_stream.csv → Fabric Eventstream
# ================================================

import pandas as pd
import json
import time
from datetime import datetime
from azure.eventhub import EventHubProducerClient, EventData

# ⚠️ Buraya kendi connection string'ini yapıştır
CONNECTION_STRING = "Endpoint=sb://esehamgejb0kif621ldb4g.servicebus.windows.net/;SharedAccessKeyName=key_0b735b27-188e-4d2a-8bbc-504eab78f86f;SharedAccessKey=4aFO3qGwtsJOqcivZ2SiBXZ4gutkd5KXw+AEhNzqurw=;EntityPath=esehamgejb0kif621ldb4g_eh"
EVENTHUB_NAME = "esehamgejb0kif621ldb4g_eh"

# CSV dosyasını oku
df = pd.read_csv("/app/data/hotel_raw_stream.csv")
print(f"Stream verisi hazır: {len(df)} satır")
print("Eventstream'e gönderiliyor...")

# Event Hub client oluştur
producer = EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION_STRING,
    eventhub_name=EVENTHUB_NAME
)

# Satırları tek tek olay olarak gönder
with producer:
    for index, row in df.iterrows():
        event = row.to_dict()
        event["timestamp"] = datetime.now().isoformat()
        event["event_id"] = int(index)
        
        event_data_batch = producer.create_batch()
        event_data_batch.add(EventData(json.dumps(event, default=str)))
        producer.send_batch(event_data_batch)
        
        if index % 100 == 0:
            print(f"✅ {index} olay gönderildi...")
        
        time.sleep(0.01)

print("✅ Stream tamamlandı!")