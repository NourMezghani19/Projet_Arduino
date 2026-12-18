// =====================================================================
// EcoStream - station-01 : ESP32-S3, capteur ÉMULÉ (pas de BME280)
// Le sujet l'autorise : « Sans capteurs disponibles, les mesures sont
// simulées en conservant le même contrat JSON » -> source = "synthetic".
// Le jour où un BME280 est disponible, utiliser firmware_bme280.ino.
//
// Carte Arduino IDE : ESP32S3 Dev Module, USB CDC On Boot = Enabled
// Bibliothèque : ArduinoJson (Benoit Blanchon)
// =====================================================================
#include <WiFi.h>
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

const char* STATION_ID = "station-01";
const char* MQTT_TOPIC = "env/stations/station-01/measurements";
const unsigned long PERIODE_MS = 3000;     // une mesure toutes les 3 s (sujet : 2 à 5 s)
const float PROBA_MANQUANT = 0.02f;        // 2 % de mesures "missing" (test qualité)

esp_mqtt_client_handle_t mqtt_client = nullptr;
unsigned long lastPublishMs = 0;
uint32_t seq = 0;
int stepCount = 0;
bool picDemande = false;
const int BOUTON_BOOT = 0;                 // bouton BOOT = pic de démonstration

// Dérives lentes (marche aléatoire) pour un signal réaliste
float driftT = 0.0f, driftH = 0.0f, driftP = 0.0f;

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

void setup() {
  Serial.begin(115200);
  delay(1500);
  pinMode(BOUTON_BOOT, INPUT_PULLUP);

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  WiFi.setAutoReconnect(true);              // reconnexion Wi-Fi automatique
  Serial.print("Connexion Wi-Fi");
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.printf("\nWi-Fi connecté ! IP ESP32 : %s\n", WiFi.localIP().toString().c_str());

  configTime(0, 0, "pool.ntp.org", "time.nist.gov");   // horloge UTC par NTP

  esp_mqtt_client_config_t mqtt_cfg = {};
  mqtt_cfg.broker.address.uri = MQTT_URI;
  mqtt_cfg.credentials.username = MQTT_USER;
  mqtt_cfg.credentials.authentication.password = MQTT_PASS;
  mqtt_client = esp_mqtt_client_init(&mqtt_cfg);    // reconnexion MQTT automatique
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

  // ---- Émulation du BME280 : cycle lent + dérive + bruit de mesure ----
  float cycle = sinf((float)stepCount / 200.0f) * 2.0f;
  driftT = 0.99f * driftT + randFloat(-0.03f, 0.03f);
  driftH = 0.99f * driftH + randFloat(-0.10f, 0.10f);
  driftP = 0.999f * driftP + randFloat(-0.02f, 0.02f);
  float tempC = 21.5f + cycle + driftT + randFloat(-0.05f, 0.05f);
  float hum = 48.0f - 2.0f * cycle + driftH + randFloat(-0.2f, 0.2f);
  float pres = 1013.0f + driftP + randFloat(-0.05f, 0.05f);
  if (picDemande) {                         // anomalie de démonstration
    tempC += 12.0f;
    picDemande = false;
  }
  bool manquant = randFloat(0.0f, 1.0f) < PROBA_MANQUANT;

  JsonDocument doc;
  doc["event_id"] = generateUUID();
  doc["schema_version"] = "1.0";
  doc["station_id"] = STATION_ID;
  doc["timestamp_utc"] = tsBuf;
  if (manquant) {                           // règle du contrat : null + "missing"
    doc["temperature_c"] = nullptr;
    doc["quality_flag"] = "missing";
  } else {
    doc["temperature_c"] = arrondi(tempC);
    doc["quality_flag"] = "ok";
  }
  doc["humidity_pct"] = arrondi(hum);
  doc["pressure_hpa"] = arrondi(pres);
  doc["pm25_ugm3"] = nullptr;               // pas de capteur de particules
  doc["source"] = "synthetic";              // valeur autorisée par le contrat
  doc["seq"] = seq++;                       // compteur pour mesurer les pertes

  String jsonStr;
  serializeJson(doc, jsonStr);

  int msgId = esp_mqtt_client_publish(
    mqtt_client, MQTT_TOPIC, jsonStr.c_str(), jsonStr.length(), 1, 0);  // QoS 1

  Serial.printf("[ESP32 -> MQTT QoS 1] id=%d | %s\n", msgId, jsonStr.c_str());
  stepCount++;
}
