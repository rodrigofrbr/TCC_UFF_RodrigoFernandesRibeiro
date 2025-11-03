#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <math.h>
#include "esp_sntp.h"     // NTP
#include <sys/time.h>     // gettimeofday/localtime_r
#include <string.h>       // strcmp/strstr

// ==================== REDE/MQTT ====================
const char* ssid = "";
const char* password = "";
const char* mqtt_server = "";
const int   mqtt_port   = 1884;

// TOPICs
const char* topic_publish = "smartac/telemetry";
const char* topic_events  = "smartac/commands/#";

WiFiClient espClient;
PubSubClient client(espClient);

// ==================== PARÂMETROS ====================
const TickType_t SIM_PERIOD_MS  = 500;   // passo do modelo
const TickType_t MQTT_PERIOD_MS = 5000;  // telemetria

const float alpha = 0.01f;
const float beta  = 0.05f;

// ==================== FUSO/NTP ====================
static const char* TZ_POSIX = "<-03>3";          // UTC-3 (sem DST)
static const char* NTP1 = "pool.ntp.org";
static const char* NTP2 = "time.google.com";
static const char* NTP3 = "a.st1.ntp.br";

static volatile bool g_time_synced = false;
static void onTimeSync(struct timeval* tv) { g_time_synced = true; }

static bool waitForTimeSync(uint32_t timeout_ms = 15000) {
  g_time_synced = false;
  sntp_set_time_sync_notification_cb(onTimeSync);
  uint32_t start = millis();
  struct tm tmcheck{};
  while (millis() - start < timeout_ms) {
    if (getLocalTime(&tmcheck, 200)) {
      if (tmcheck.tm_year + 1900 >= 2022) return true; 
    }
    delay(100);
  }
  return false;
}

static void now_iso8601(char out[32]) {
  struct timeval tv; gettimeofday(&tv, nullptr);
  struct tm tm; localtime_r(&tv.tv_sec, &tm);
  snprintf(out, 32, "%04d-%02d-%02dT%02d:%02d:%02d.%03ld",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
           tm.tm_hour, tm.tm_min, tm.tm_sec, tv.tv_usec/1000);
}

// ==================== ESTADO DO DISPOSITIVO ====================
struct ACState {
  bool  status_ar;
  float temperatura_ambiente;
  float temperatura_alvo;
  float gasto_energia;
};

volatile ACState state = { true, 26.0f, 22.0f, 0.0f };
SemaphoreHandle_t stateMutex;

// ======= PROTÓTIPOS (evita problema do autoproto do Arduino) =======
void atualizarTemperatura(ACState& s);
void calcularGastoEnergia(ACState& s);
String montarPayloadDitto(const ACState& s);
static void aplicarEventoTwin(const JsonDocument& doc);
void mqttCallback(char* topic, byte* payload, unsigned int length);
void ensureMqtt();
void TaskSim(void* pv);
void TaskMqtt(void* pv);

// ==================== REDE ====================
void setup_wifi() {
  Serial.printf("Conectando-se a %s\n", ssid);
  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) { delay(250); Serial.print("."); }
  Serial.printf("\nWiFi OK. IP: %s\n", WiFi.localIP().toString().c_str());
}

// --- aplica eventos do Twin ---
static void aplicarEventoTwin(const JsonDocument& doc) {
  const char* tp  = doc["topic"] | "";
  const char* path = doc["path"] | "";
  if (!strstr(tp, "/things/twin/events/modified")) return;

  // temperatura_alvo
  if (!strcmp(path, "/features/temperatura_alvo/properties/value")) {
    JsonVariantConst v = doc["value"];
    if (!v.isNull()) {
      float novo = v.as<float>();
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).temperatura_alvo = novo; xSemaphoreGive(stateMutex); }
    }
  } else if (!strcmp(path, "/features/temperatura_alvo")) {
    JsonVariantConst v = doc["value"]["properties"]["value"];
    if (!v.isNull()) {
      float novo = v.as<float>();
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).temperatura_alvo = novo; xSemaphoreGive(stateMutex); }
    }
  } else if (!strcmp(path, "/features/temperatura_alvo/properties")) {
    JsonVariantConst v = doc["value"]["value"];
    if (!v.isNull()) {
      float novo = v.as<float>();
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).temperatura_alvo = novo; xSemaphoreGive(stateMutex); }
    }
  }

  // status
  if (!strcmp(path, "/features/status/properties/value")) {
    JsonVariantConst v = doc["value"];
    if (!v.isNull()) {
      bool ligado = (v.as<int>() != 0);
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).status_ar = ligado; xSemaphoreGive(stateMutex); }
      char ts[32]; now_iso8601(ts);
      Serial.printf("->%s\n", ts);
    }
  } else if (!strcmp(path, "/features/status")) {
    JsonVariantConst v = doc["value"]["properties"]["value"];
    if (!v.isNull()) {
      bool ligado = (v.as<int>() != 0);
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).status_ar = ligado; xSemaphoreGive(stateMutex); }
      char ts[32]; now_iso8601(ts);
      Serial.printf("->%s\n", ts);
    }
  } else if (!strcmp(path, "/features/status/properties")) {
    JsonVariantConst v = doc["value"]["value"];
    if (!v.isNull()) {
      bool ligado = (v.as<int>() != 0);
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { ((ACState&)state).status_ar = ligado; xSemaphoreGive(stateMutex); }
      char ts[32]; now_iso8601(ts);
      Serial.printf("->%s\n", ts);
    }
  }
}

// --- callback MQTT ---
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  StaticJsonDocument<2048> doc;
  DeserializationError err = deserializeJson(doc, payload, length);
  if (err) {
    //Serial.printf("%s -> [RX] payload inválido (%s) em '%s'\n", ts, err.c_str(), topic);
    return;
  }

  aplicarEventoTwin(doc);

  const char* t = doc["topic"] | "";
  //Serial.printf("%s -> [RX] %s\n", ts, t[0] ? t : "(sem campo topic)");
}

void ensureMqtt() {
  while (!client.connected()) {
    Serial.print("[MQTT] Conectando...");
    if (client.connect("ESP32Client")) {
      Serial.println("conectado!");
      client.subscribe(topic_events);
    } else {
      Serial.printf("falhou, rc=%d. Retentando...\n", client.state());
      vTaskDelay(pdMS_TO_TICKS(1500));
    }
  }
}

// ==================== LÓGICA DO MODELO ====================
void atualizarTemperatura(ACState& s) {
  if (s.status_ar) s.temperatura_ambiente += alpha * (s.temperatura_alvo - s.temperatura_ambiente);
  else if (s.temperatura_ambiente < 30.0f) s.temperatura_ambiente = fminf(30.0f, s.temperatura_ambiente + beta);
}

void calcularGastoEnergia(ACState& s) {
  const int delta = s.status_ar ? 1 : 0;
  s.gasto_energia = delta * (1.0f + 0.5f * fabsf(s.temperatura_ambiente - s.temperatura_alvo));
}

String montarPayloadDitto(const ACState& s) {
  String p = "{";
  p += "\"topic\":\"org.example/smartac/things/twin/commands/modify\",";
  p += "\"headers\":{},";
  p += "\"path\":\"/features\",";
  p += "\"value\":{";
  p += "\"status\":{\"properties\":{\"value\":" + String(s.status_ar ? 1 : 0) + "}},";
  p += "\"temperatura_ambiente\":{\"properties\":{\"value\":" + String(s.temperatura_ambiente, 2) + "}},";
  p += "\"temperatura_alvo\":{\"properties\":{\"value\":" + String(s.temperatura_alvo, 2) + "}},";
  p += "\"gasto_energia\":{\"properties\":{\"value\":" + String(s.gasto_energia, 2) + "}}";
  p += "}}";
  return p;
}

// ==================== TASKS ====================
void TaskSim(void* pv) {
  TickType_t last = xTaskGetTickCount();
  for (;;) {
    if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) {
      ACState s = *((ACState*)&state);
      atualizarTemperatura(s);
      calcularGastoEnergia(s);
      *((ACState*)&state) = s;
      xSemaphoreGive(stateMutex);
    }
    vTaskDelayUntil(&last, pdMS_TO_TICKS(SIM_PERIOD_MS));
  }
}

void TaskMqtt(void* pv) {
  TickType_t last = xTaskGetTickCount();
  client.setKeepAlive(30);
  client.setBufferSize(2048);

  for (;;) {
    ensureMqtt();
    client.loop();

    if ((xTaskGetTickCount() - last) >= pdMS_TO_TICKS(MQTT_PERIOD_MS)) {
      ACState snap;
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) {
        snap = *((ACState*)&state);
        xSemaphoreGive(stateMutex);
      }

      String payload = montarPayloadDitto(snap);

      bool ok = client.publish(topic_publish, payload.c_str());
      //Serial.printf("%s -> [TX] twin/modify%s\n", ts, ok ? "" : " (FALHA)");

      last = xTaskGetTickCount();
    }
    vTaskDelay(pdMS_TO_TICKS(5));
  }
}

// ==================== ARDUINO ====================
void setup() {
  Serial.begin(115200);
  randomSeed(esp_random());

  setup_wifi();

  client.setServer(mqtt_server, mqtt_port);
  client.setCallback(mqttCallback);

  // ——— NTP ———
  configTzTime(TZ_POSIX, NTP1, NTP2, NTP3);
  Serial.print("Sincronizando NTP...");
  bool ok = waitForTimeSync(15000);
  Serial.println(ok ? " ok" : " falhou (seguindo assim mesmo)");

  stateMutex = xSemaphoreCreateMutex();

  xTaskCreatePinnedToCore(TaskSim,  "TaskSim",  4096, nullptr, 1, nullptr, 0); // Core 0
  xTaskCreatePinnedToCore(TaskMqtt, "TaskMqtt", 6144, nullptr, 2, nullptr, 1); // Core 1
}

void loop() {
  // vazio
}
