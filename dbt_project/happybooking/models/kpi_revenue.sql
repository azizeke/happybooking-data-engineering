-- ================================================
-- Gold Model: kpi_revenue
-- Gelir KPI tablosu
-- ================================================

{{ config(materialized='table') }}

SELECT
    booking_date,
    country,
    city,
    hotel_type,
    room_type,
    COUNT(booking_id)           as total_bookings,
    SUM(total_price)            as total_revenue,
    AVG(total_price)            as avg_revenue,
    SUM(tax_amount)             as total_tax,
    SUM(service_fee)            as total_service_fee,
    SUM(CASE WHEN is_cancelled = 'True' 
        THEN 1 ELSE 0 END)      as cancelled_bookings,
    SUM(CASE WHEN is_cancelled = 'False' 
        THEN total_price ELSE 0 END) as confirmed_revenue
FROM {{ source('bronze', 'silver_hotel_bookings') }}
WHERE booking_date IS NOT NULL
GROUP BY 
    booking_date,
    country,
    city,
    hotel_type,
    room_type