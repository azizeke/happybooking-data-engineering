import pandas as pd

# Orijinal veriyi oku
print("Veri okunuyor, biraz bekle (büyük dosya)...")
df = pd.read_csv("data/booking_dirty.csv")
print(f"Toplam satır: {len(df)}")

# %70 batch, %30 stream olarak böl
batch = df.sample(frac=0.7, random_state=42)
stream = df.drop(batch.index)

# Kaydet
batch.to_csv("data/hotel_raw_batch.csv", index=False)
print(f"Batch kaydedildi: {len(batch)} satır")

stream.to_csv("data/hotel_raw_stream.csv", index=False)
print(f"Stream kaydedildi: {len(stream)} satır")

print("Tamamlandı!")