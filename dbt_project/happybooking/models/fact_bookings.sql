-- ================================================
-- Gold Model: fact_bookings
-- Rezervasyon olgu tablosu
-- ================================================

{{ config(materialized='table') }}

SELECT
    booking_id,
    hotel_id,
    customer_id,
    booking_date,
    checkin_date,
    checkout_date,
    nights,
    adults,
    children,
    room_type,
    booking_channel,
    total_price,
    room_price,
    tax_amount,
    service_fee,
    is_cancelled,
    payment_method,
    payment_status,
    booking_status,
    source_file,
    ingestion_timestamp
FROM {{ source('bronze', 'silver_hotel_bookings') }}
WHERE booking_id IS NOT NULL
  AND total_price > 0