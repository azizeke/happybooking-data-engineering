# ================================================
# Adım 1: Bronze - Batch Veri Yükleme
# hotel_raw_batch.csv → Bronze Lakehouse (Delta)
# ================================================

from pyspark.sql.functions import col, to_date, current_timestamp, lit, trim

# Spark tarih parser ayarı
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

# Veriyi oku
df = spark.read.csv("Files/hotel_raw_batch.csv", header=True, inferSchema=True)
print(f"Toplam satır: {df.count()}")

# Tarih kolonlarını trim yap ve dönüştür
df = df.withColumn("booking_date", to_date(trim(col("booking_date")), "yyyy-MM-dd")) \
       .withColumn("checkin_date", to_date(trim(col("checkin_date")), "yyyy-MM-dd")) \
       .withColumn("checkout_date", to_date(trim(col("checkout_date")), "yyyy-MM-dd"))

# Yükleme zamanı ve kaynak dosya ekle (versiyonlama)
df = df.withColumn("ingestion_timestamp", current_timestamp()) \
       .withColumn("source_file", lit("hotel_raw_batch.csv"))

# Delta formatında Bronze'a yaz
df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("hotel_raw_batch")

print("✅ Bronze'a Delta formatında yazıldı!")