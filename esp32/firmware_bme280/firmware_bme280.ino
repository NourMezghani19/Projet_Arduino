// =====================================================================
// EcoStream - station-01 : ESP32-S3 (NeuroBoard S3) + capteur BME280
// Mesure réelle : température, humidité, pression -> MQTT QoS 1 -> Raspberry Pi
// Bibliothèques Arduino : "Adafruit BME280 Library", "Adafruit Unified Sensor",
//                         "ArduinoJson" (Benoit Blanchon)
// Carte : ESP32S3 Dev Module, USB CDC On Boot = Enabled
// =====================================================================
#include <WiFi.h>
#include <Wire.h>
#include <Adafruit_Sensor.h>
#include <Adafruit_BME280.h>
#include <ArduinoJson.h>
#include <mqtt_client.h>
#include <time.h>
#include <math.h>
#include "esp_random.h"

// ======================= À MODIFIER =======================
// Avant chaque "git push", remplace ces valeurs par des XXXX
const char* WIFI_SSID = "NOM_DU_WIFI";
const char* WIFI_PASS = "MOT_DE_PASSE_WIFI";
const char* MQTT_URI  = "mqtt://IP_DU_BROKER:1883";  // IP du Raspberry Pi (ou du PC)
const char* MQTT_USER = "ecostream_user";
const char* MQTT_PASS = "MOT_DE_PASSE_MQTT";
// ==========================================================

// Broches I2C du BME280 sur l'ESP32-S3
const int I2C_SDA = 8;    // fil SDA du BME280 -> GPIO 8
const int I2C_SCL = 9;    // fil SCL du BME280 -> GPIO 9

const char* STATION_ID = "station-01";
const char* MQTT_TOPIC = "env/stations/station-01/measurements";
const unsigned long PERIODE_MS = 3000;   // une mesure toutes les 3 s

Adafruit_BME280 bme;
bool bmeOk = false;
esp_mqtt_client_handle_t mqtt_client = nullptr;
unsigned long lastPublishMs = 0;
uint32_t seq = 0;
bool picDemande = false;
const int BOUTON_BOOT = 0;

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

float arrondi(float v) {
  return roundf(v * 100.0f) / 100.0f;
}

bool demarrerBME() {
  // Adresse 0x76 (SDO relié à GND) ou 0x77 (SDO relié à 3V3)
  if (bme.begin(0x76, &Wire)) { Serial.println("[BME280] trouvé en 0x76"); return true; }
  if (bme.begin(0x77, &Wire)) { Serial.println("[BME280] trouvé en 0x77"); return true; }
  Serial.println("[BME280] INTROUVABLE : vérifie le câblage (VIN, GND, SDA=8, SCL=9)");
  return false;
}

void setup() {
  Serial.begin(115200);
  delay(1500);
  pinMode(BOUTON_BOOT, INPUT_PULLUP);

  Wire.begin(I2C_SDA, I2C_SCL);
  bmeOk = demarrerBME();

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  WiFi.setAutoReconnect(true);
  Serial.print("Connexion Wi-Fi");
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.printf("\nWi-Fi connecté ! IP ESP32 : %s\n", WiFi.localIP().toString().c_str());

  configTime(0, 0, "pool.ntp.org", "time.nist.gov");   // heure UTC

  esp_mqtt_client_config_t mqtt_cfg = {};
  mqtt_cfg.broker.address.uri = MQTT_URI;
  mqtt_cfg.credentials.username = MQTT_USER;
  mqtt_cfg.credentials.authentication.password = MQTT_PASS;
  mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
  esp_mqtt_client_start(mqtt_client);
}

void loop() {
  // Bouton BOOT = pic artificiel de +12 °C (démo d'anomalie)
  if (digitalRead(BOUTON_BOOT) == LOW && !picDemande) {
    picDemande = true;
    Serial.println("[BOUTON] Pic demandé");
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

  // Si le capteur a été débranché, on retente de le démarrer
  if (!bmeOk) bmeOk = demarrerBME();

  float t = NAN, h = NAN, p = NAN;
  if (bmeOk) {
    t = bme.readTemperature();          // °C
    h = bme.readHumidity();             // %
    p = bme.readPressure() / 100.0f;    // Pa -> hPa
  }
  bool lectureOk = !isnan(t) && !isnan(h) && !isnan(p);

  JsonDocument doc;
  doc["event_id"] = generateUUID();
  doc["schema_version"] = "1.0";
  doc["station_id"] = STATION_ID;
  doc["timestamp_utc"] = tsBuf;
  if (lectureOk) {
    float tempC = arrondi(t);
    if (picDemande) { tempC = arrondi(t + 12.0f); picDemande = false; }
    doc["temperature_c"] = tempC;
    doc["humidity_pct"] = arrondi(h);
    doc["pressure_hpa"] = arrondi(p);
    doc["quality_flag"] = "ok";
  } else {
    // Contrat : valeur null + quality_flag = "missing"
    doc["temperature_c"] = nullptr;
    doc["humidity_pct"] = nullptr;
    doc["pressure_hpa"] = nullptr;
    doc["quality_flag"] = "missing";
  }
  doc["pm25_ugm3"] = nullptr;          // pas de capteur de particules
  doc["source"] = "sensor";            // mesure réelle
  doc["seq"] = seq++;                  // compteur pour mesurer les pertes

  String jsonStr;
  serializeJson(doc, jsonStr);

  int msgId = esp_mqtt_client_publish(
    mqtt_client, MQTT_TOPIC, jsonStr.c_str(), jsonStr.length(), 1, 0);

  Serial.printf("[ESP32 -> MQTT QoS 1] id=%d | %s\n", msgId, jsonStr.c_str());
}
