// =====================================================================
// EcoStream - station-01 : ESP32-S3 + MPU-6050 (option sans BME280)
// Le MPU-6050 est un accéléromètre/gyroscope : il NE mesure NI l'humidité
// NI la pression. Il contient seulement un capteur de température interne
// (température de la puce, environ ±2-3 °C par rapport à l'air).
// -> temperature_c = mesure RÉELLE du MPU-6050
// -> humidity_pct et pressure_hpa = valeurs émulées (même contrat JSON)
// source = "sensor" car la température est réelle (à expliquer dans le rapport).
//
// Câblage : VCC -> 3V3, GND -> GND, SCL -> GPIO 9, SDA -> GPIO 8
//           (XCL, XDA, AD0, INT : non branchés). Adresse I2C 0x68.
// Aucune bibliothèque supplémentaire : lecture directe des registres.
// =====================================================================
#include <WiFi.h>
#include <Wire.h>
#include <ArduinoJson.h>
#include <mqtt_client.h>
#include <time.h>
#include <math.h>
#include "esp_random.h"

// ======================= À MODIFIER =======================
const char* WIFI_SSID = "NOM_DU_WIFI";
const char* WIFI_PASS = "MOT_DE_PASSE_WIFI";
const char* MQTT_URI  = "mqtt://IP_DU_BROKER:1883";  // IP du Raspberry Pi (ou du PC)
const char* MQTT_USER = "ecostream_user";
const char* MQTT_PASS = "MOT_DE_PASSE_MQTT";
// ==========================================================

const int I2C_SDA = 8;
const int I2C_SCL = 9;
const uint8_t MPU_ADDR = 0x68;

const char* STATION_ID = "station-01";
const char* MQTT_TOPIC = "env/stations/station-01/measurements";
const unsigned long PERIODE_MS = 3000;

esp_mqtt_client_handle_t mqtt_client = nullptr;
unsigned long lastPublishMs = 0;
uint32_t seq = 0;
int stepCount = 0;
bool picDemande = false;
bool mpuOk = false;
const int BOUTON_BOOT = 0;
float driftH = 0.0f, driftP = 0.0f;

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
  if (!getLocalTime(&timeinfo, 2000)) return false;
  if (timeinfo.tm_year + 1900 < 2025) return false;
  strftime(outBuf, len, "%Y-%m-%dT%H:%M:%SZ", &timeinfo);
  return true;
}

float randFloat(float minVal, float maxVal) {
  float ratio = (float)esp_random() / (float)UINT32_MAX;
  return minVal + ratio * (maxVal - minVal);
}

float arrondi(float v) {
  return roundf(v * 100.0f) / 100.0f;
}

bool demarrerMPU() {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(0x6B);            // registre PWR_MGMT_1
  Wire.write(0x00);            // sortir du mode veille
  bool ok = (Wire.endTransmission() == 0);
  Serial.println(ok ? "[MPU-6050] trouvé en 0x68" :
                      "[MPU-6050] INTROUVABLE : vérifie VCC, GND, SDA=8, SCL=9");
  return ok;
}

// Renvoie NAN si la lecture échoue
float lireTemperatureMPU() {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(0x41);            // registre TEMP_OUT_H
  if (Wire.endTransmission(false) != 0) return NAN;
  if (Wire.requestFrom((int)MPU_ADDR, 2) != 2) return NAN;
  int16_t raw = (Wire.read() << 8) | Wire.read();
  return raw / 340.0f + 36.53f;   // formule de la documentation InvenSense
}

void setup() {
  Serial.begin(115200);
  delay(1500);
  pinMode(BOUTON_BOOT, INPUT_PULLUP);

  Wire.begin(I2C_SDA, I2C_SCL);
  mpuOk = demarrerMPU();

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
  if (digitalRead(BOUTON_BOOT) == LOW && !picDemande) {
    picDemande = true;
    Serial.println("[BOUTON] Pic de température demandé");
  }

  if (WiFi.status() != WL_CONNECTED || mqtt_client == nullptr) {
    delay(50);
    return;
  }

  unsigned long nowMs = millis();
  if (nowMs - lastPublishMs < PERIODE_MS) {
    delay(50);
    return;
  }
  lastPublishMs = nowMs;

  char tsBuf[32];
  if (!getUtcIsoTime(tsBuf, sizeof(tsBuf))) {
    Serial.println("[NTP] Attente de synchronisation de l'heure UTC...");
    return;
  }

  if (!mpuOk) mpuOk = demarrerMPU();
  float t = mpuOk ? lireTemperatureMPU() : NAN;

  float cycle = sinf((float)stepCount / 200.0f) * 2.0f;
  driftH = 0.99f * driftH + randFloat(-0.10f, 0.10f);
  driftP = 0.999f * driftP + randFloat(-0.02f, 0.02f);

  JsonDocument doc;
  doc["event_id"] = generateUUID();
  doc["schema_version"] = "1.0";
  doc["station_id"] = STATION_ID;
  doc["timestamp_utc"] = tsBuf;
  if (isnan(t)) {
    doc["temperature_c"] = nullptr;
    doc["quality_flag"] = "missing";
  } else {
    float tempC = t;
    if (picDemande) { tempC += 12.0f; picDemande = false; }
    doc["temperature_c"] = arrondi(tempC);
    doc["quality_flag"] = "ok";
  }
  doc["humidity_pct"] = arrondi(48.0f - 2.0f * cycle + driftH + randFloat(-0.2f, 0.2f));
  doc["pressure_hpa"] = arrondi(1013.0f + driftP + randFloat(-0.05f, 0.05f));
  doc["pm25_ugm3"] = nullptr;
  doc["source"] = "sensor";
  doc["seq"] = seq++;

  String jsonStr;
  serializeJson(doc, jsonStr);
  int msgId = esp_mqtt_client_publish(
    mqtt_client, MQTT_TOPIC, jsonStr.c_str(), jsonStr.length(), 1, 0);
  Serial.printf("[ESP32 -> MQTT QoS 1] id=%d | %s\n", msgId, jsonStr.c_str());
  stepCount++;
}
