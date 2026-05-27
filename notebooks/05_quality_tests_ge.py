from pyspark.sql.functions import col
import json
from datetime import datetime

print("Silver verisi okunuyor...")
df = spark.read.table("silver_hotel_bookings")
total_rows = df.count()
print(f"Toplam satir: {total_rows}")

results = []

# TEST 1: NULL kontrolu
print("Test 1: NULL kontrolu...")
key_cols = ["booking_id", "hotel_id", "customer_id", "checkin_date", "checkout_date", "total_price"]
for col_name in key_cols:
    null_count = df.filter(col(col_name).isNull()).count()
    status = "PASSED" if null_count == 0 else "FAILED"
    results.append({"test": "not_null", "column": col_name, "null_count": null_count, "status": status})
    print(f"{status} - {col_name}: {null_count} NULL")

# TEST 2: Unique kontrolu
print("Test 2: Unique kontrolu...")
total = df.count()
unique = df.select("booking_id").distinct().count()
status = "PASSED" if total == unique else "FAILED"
results.append({"test": "unique", "column": "booking_id", "total": total, "unique": unique, "status": status})
print(f"{status} - booking_id: {total} toplam, {unique} unique")

# TEST 3: Schema dogrulama
print("Test 3: Schema dogrulama...")
expected_cols = ["booking_id", "hotel_id", "customer_id", "checkin_date", "checkout_date", "total_price", "nights", "adults"]
actual_cols = df.columns
for col_name in expected_cols:
    status = "PASSED" if col_name in actual_cols else "FAILED"
    results.append({"test": "schema", "column": col_name, "status": status})
    print(f"{status} - {col_name}")

# TEST 4: Tarih dogrulama
print("Test 4: Tarih dogrulama...")
invalid_dates = df.filter(col("checkin_date").isNull() | col("checkout_date").isNull()).count()
status = "PASSED" if invalid_dates == 0 else "FAILED"
results.append({"test": "date_format", "column": "checkin_date", "invalid_count": invalid_dates, "status": status})
print(f"{status} - Gecersiz tarih: {invalid_dates}")

# RAPOR
passed = sum(1 for r in results if r["status"] == "PASSED")
failed = sum(1 for r in results if r["status"] == "FAILED")
print(f"\nGecen testler: {passed}")
print(f"Basarisiz testler: {failed}")

report_df = spark.createDataFrame([{
    "run_date": datetime.now().isoformat(),
    "total_rows": total_rows,
    "tests_passed": passed,
    "tests_failed": failed,
    "report_json": json.dumps(results)
}])

report_df.write.format("delta").mode("overwrite").saveAsTable("ge_quality_report")
print("GE raporu kaydedildi!")