# ================================================
# Adım 5: Silver Dönüşümleri - Veri Temizleme
# Bronze → Silver Lakehouse
# ================================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

print("Bronze'dan veri okunuyor...")
df = spark.read.table("hotel_raw_batch")
print(f"Ham veri satır sayısı: {df.count()}")

# NULL DEĞERLERİ KALDIR
print("NULL değerler temizleniyor...")
key_columns = ["booking_id", "hotel_id", "customer_id", "checkin_date", "checkout_date", "total_price"]
df = df.dropna(subset=key_columns)
print(f"NULL temizleme sonrası: {df.count()}")

# TEKERLERİ KALDIR
print("Tekrar eden kayıtlar kaldırılıyor...")
df = df.dropDuplicates(["booking_id"])
print(f"Duplicate temizleme sonrası: {df.count()}")

# VERİ TİPLERİNİ DÜZELT
print("Veri tipleri düzeltiliyor...")
df = df.withColumn("total_price", col("total_price").cast(DoubleType())) \
       .withColumn("room_price", col("room_price").cast(DoubleType())) \
       .withColumn("tax_amount", col("tax_amount").cast(DoubleType())) \
       .withColumn("service_fee", col("service_fee").cast(DoubleType())) \
       .withColumn("nights", col("nights").cast(IntegerType())) \
       .withColumn("adults", col("adults").cast(IntegerType())) \
       .withColumn("children", col("children").cast(IntegerType())) \
       .withColumn("star_rating", col("star_rating").cast(IntegerType()))

# TARİH FORMATLARI
print("Tarih formatları standartlaştırılıyor...")
df = df.withColumn("checkin_date", to_date(trim(col("checkin_date")), "yyyy-MM-dd")) \
       .withColumn("checkout_date", to_date(trim(col("checkout_date")), "yyyy-MM-dd")) \
       .withColumn("booking_date", to_date(trim(col("booking_date")), "yyyy-MM-dd"))

# METİN SORUNLARI
print("Metin sorunları düzeltiliyor...")
df = df.withColumn("hotel_name", trim(col("hotel_name"))) \
       .withColumn("city", trim(col("city"))) \
       .withColumn("country", trim(col("country"))) \
       .withColumn("hotel_type", trim(col("hotel_type")))

# YANLIŞ DEĞERLERİ KALDIR
print("Yanlış değerler kaldırılıyor...")
df = df.filter(col("total_price") > 0) \
       .filter(col("nights") > 0) \
       .filter(col("adults") > 0) \
       .filter(col("star_rating").between(1, 5))

print(f"Temizleme sonrası toplam satır: {df.count()}")

# Silver'a Yaz
print("Silver'a yazılıyor...")
df = df.withColumn("silver_timestamp", current_timestamp())
df.write.format("delta").mode("overwrite").saveAsTable("silver_hotel_bookings")
print("Silver dönüşümü tamamlandı!")