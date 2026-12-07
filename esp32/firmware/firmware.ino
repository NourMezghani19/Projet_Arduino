#include <WiFi.h>
#include <ArduinoJson.h>
#include <mqtt_client.h>
#include <time.h>
#include <math.h>
#include "esp_random.h"

const char* WIFI_SSID = "OMNES Education";
const char* WIFI_PASS = "emwPo@1u3rLLMsm";
const char* MQTT_URI  = "mqtt://10.5.16.140:1883"; // IPv4 locale de ton PC
const char* MQTT_USER = "ecostream_user";
const char* MQTT_PASS = "mot_de_passe_mqtt_a_changer";
const char* STATION_ID = "station-01";
const char* MQTT_TOPIC = "env/stations/station-01/measurements";

esp_mqtt_client_handle_t mqtt_client = nullptr;
unsigned long lastPublishMs = 0;
int stepCount = 0;

String generateUUID() {
  uint8_t b[16];
  esp_fill_random(b, 16);
  b[6] = (b[6] & 0x0F) | 0x40;
  b[8] = (b[8] & 0x3F) | 0x80;
  char buf[37];
  snprintf(buf, sizeof(buf),
           "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
           b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
           b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
  return String(buf);
}

bool getUtcIsoTime(char* outBuf, size_t len) {
  struct tm timeinfo;
  if (!getLocalTime(&timeinfo, 2000)) {
    return false;
  }
  if (timeinfo.tm_year + 1900 < 2025) {
    return false;
  }
  strftime(outBuf, len, "%Y-%m-%dT%H:%M:%SZ", &timeinfo);
  return true;
}

float randFloat(float minVal, float maxVal) {
  uint32_t r = esp_random();
  float ratio = (float)r / (float)UINT32_MAX;
  return minVal + ratio * (maxVal - minVal);
}

void setup() {
  Serial.begin(115200);
  delay(500);

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  WiFi.setAutoReconnect(true);

  Serial.print("Connexion Wi-Fi");
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.printf("\nWi-Fi connecté ! IP ESP32 : %s\n", WiFi.localIP().toString().c_str());

  configTime(0, 0, "pool.ntp.org", "time.nist.gov");

  esp_mqtt_client_config_t mqtt_cfg = {};
  mqtt_cfg.broker.address.uri = MQTT_URI;
  mqtt_cfg.credentials.username = MQTT_USER;
  mqtt_cfg.credentials.authentication.password = MQTT_PASS;

  mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
  esp_mqtt_client_start(mqtt_client);
}

void loop() {
  if (WiFi.status() != WL_CONNECTED || mqtt_client == nullptr) {
    delay(500);
    return;
  }

  unsigned long nowMs = millis();
  if (nowMs - lastPublishMs < 3000) {
    delay(50);
    return;
  }
  lastPublishMs = nowMs;

  char tsBuf[32];
  if (!getUtcIsoTime(tsBuf, sizeof(tsBuf))) {
    Serial.println("[NTP] Attente de synchronisation de l'heure UTC...");
    return;
  }

  float cycle = sinf((float)stepCount / 20.0f) * 3.0f;
  float tempC = roundf((21.5f + cycle + randFloat(-0.4f, 0.4f)) * 100.0f) / 100.0f;
  float humPct = roundf((52.0f - cycle + randFloat(-1.0f, 1.0f)) * 100.0f) / 100.0f;
  if (humPct < 0.0f) humPct = 0.0f;
  if (humPct > 100.0f) humPct = 100.0f;
  float presHpa = roundf((1013.2f + randFloat(-0.8f, 0.8f)) * 100.0f) / 100.0f;
  float pm25 = roundf((12.0f + randFloat(0.0f, 5.0f)) * 100.0f) / 100.0f;

  JsonDocument doc;
  doc["event_id"] = generateUUID();
  doc["schema_version"] = "1.0";
  doc["station_id"] = STATION_ID;
  doc["timestamp_utc"] = tsBuf;
  doc["temperature_c"] = tempC;
  doc["humidity_pct"] = humPct;
  doc["pressure_hpa"] = presHpa;
  doc["pm25_ugm3"] = pm25;
  doc["source"] = "esp32-sim";
  doc["quality_flag"] = "ok";

  String jsonStr;
  serializeJson(doc, jsonStr);

  int msgId = esp_mqtt_client_publish(
    mqtt_client,
    MQTT_TOPIC,
    jsonStr.c_str(),
    jsonStr.length(),
    1, // QoS 1
    0
  );

  Serial.printf("[ESP32 -> MQTT QoS 1] id=%d | %s\n", msgId, jsonStr.c_str());
  stepCount++;
}