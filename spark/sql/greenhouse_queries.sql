-- Gold analytics queries used by the dashboard and oral demonstration.
SELECT greenhouse_id, hour, temperature, air_humidity, soil_moisture, light_intensity
FROM gold_greenhouse_hourly
ORDER BY hour DESC;

SELECT greenhouse_id, alert_type, hour
FROM gold_alerts
ORDER BY hour DESC;
