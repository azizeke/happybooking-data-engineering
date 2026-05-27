-- ================================================
-- Gold Model: dim_city
-- Şehir boyut tablosu
-- ================================================

{{ config(materialized='table') }}

SELECT
    DISTINCT
    city,
    country,
    COUNT(booking_id) as total_bookings,
    AVG(total_price) as avg_booking_price,
    SUM(total_price) as total_revenue
FROM {{ source('bronze', 'silver_hotel_bookings') }}
WHERE city IS NOT NULL
  AND country IS NOT NULL
GROUP BY city, country