# Simulation matérielle alternative avec Wokwi ESP32

Le simulateur Python (`ingestion/simulator/simulator.py`) peut être remplacé ou complété par des microcontrôleurs **ESP32** simulés dans [Wokwi](https://wokwi.com/) publiant exactement le même contrat JSON sur le broker MQTT Mosquitto.

## Architecture MQTT ESP32

- **Topics cibles :** `serres/<greenhouse_id>/capteurs/<sensor_type>`
- **Capteurs simulés :** DHT22 (`temperature`, `air_humidity`), potentiomètre/capteur analogique (`soil_moisture`), LDR (`light_intensity`)
- **Format JSON attendu :**

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "greenhouse_id": "serre_01",
  "sensor_id": "serre_01_soil_moisture",
  "sensor_type": "soil_moisture",
  "value": 38.4,
  "unit": "percent",
  "timestamp": "2026-12-14T12:00:00Z",
  "simulation_scenario": "normal"
}
```

## Sketch Arduino / ESP32 (Wokwi)

```cpp
#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <time.h>

#define DHTPIN 15
#define DHTTYPE DHT22
#define SOIL_PIN 34
#define LDR_PIN 35

const char* SSID = "Wokwi-GUEST";
const char* PASSWORD = "";
const char* MQTT_HOST = "host.docker.internal"; // ou IP publique / tunnel vers Mosquitto:1883
const int MQTT_PORT = 1883;
const char* GREENHOUSE_ID = "serre_01";

DHT dht(DHTPIN, DHTTYPE);
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

String isoUtcNow() {
  struct tm timeinfo;
  if (!getLocalTime(&timeinfo)) {
    return "2026-12-14T00:00:00Z";
  }
  char buf[25];
  strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &timeinfo);
  return String(buf);
}

void publishMetric(const char* sensorType, float value, const char* unit) {
  char topic[96];
  snprintf(topic, sizeof(topic), "serres/%s/capteurs/%s", GREENHOUSE_ID, sensorType);

  char payload[256];
  snprintf(
    payload,
    sizeof(payload),
    "{\"event_id\":\"%s-%lu\",\"greenhouse_id\":\"%s\",\"sensor_id\":\"%s_%s\","
    "\"sensor_type\":\"%s\",\"value\":%.2f,\"unit\":\"%s\",\"timestamp\":\"%s\"}",
    GREENHOUSE_ID, millis(), GREENHOUSE_ID, GREENHOUSE_ID, sensorType,
    sensorType, value, unit, isoUtcNow().c_str()
  );
  mqtt.publish(topic, payload);
}

void setup() {
  Serial.begin(115200);
  dht.begin();
  WiFi.begin(SSID, PASSWORD);
  while (WiFi.status() != WL_CONNECTED) {
    delay(250);
  }
  configTime(0, 0, "pool.ntp.org");
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
}

void loop() {
  if (!mqtt.connected()) {
    mqtt.connect("esp32-serre-01");
  }
  mqtt.loop();

  float temp = dht.readTemperature();
  float hum = dht.readHumidity();
  float soil = map(analogRead(SOIL_PIN), 0, 4095, 0, 100);
  float lux = map(analogRead(LDR_PIN), 0, 4095, 0, 45000);

  if (!isnan(temp)) publishMetric("temperature", temp, "C");
  if (!isnan(hum)) publishMetric("air_humidity", hum, "percent");
  publishMetric("soil_moisture", soil, "percent");
  publishMetric("light_intensity", lux, "lux");

  delay(2000);
}
```

Pour connecter Wokwi Cloud à un Mosquitto local, exposez le port `1883` via un tunnel sécurisé ou exécutez la passerelle Wokwi CLI sur le même réseau que Docker Desktop.
