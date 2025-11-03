#include <WiFi.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <math.h>
#include "esp_sntp.h"        // para checar status de sync NTP
#include <sys/time.h>

// ===== REDE/WS (Ditto) =====
const char* ssid = "";
const char* password = "";
const char* DITTO_HOST = "";     // host do Ditto (porta 8080 publicada)
const uint16_t DITTO_PORT = 8080;
const char* DITTO_USER = "ditto";
const char* DITTO_PASS = "ditto";

// Thing (<ns>/<name>)
const char* THING_NS = "org.example";
const char* THING_NAME = "smartac";

// ===== SIMULAÇÃO =====
const TickType_t SIM_PERIOD_MS = 500;    // 2 Hz
const TickType_t WS_PERIOD_MS  = 5000;   // 0.2 Hz

const float alpha = 0.01f;
const float beta  = 0.05f;

// ===== FUSO/NTP =====
static const char* TZ_POSIX = "<-03>3";          // UTC-3 (sem horário de verão)
static const char* NTP1 = "pool.ntp.org";
static const char* NTP2 = "time.google.com";
static const char* NTP3 = "a.st1.ntp.br";

// ===== ESTADO =====
struct ACState {
  bool  status_ar;
  float temperatura_ambiente;
  float temperatura_alvo;
  float gasto_energia;
};

volatile ACState state = { true, 26.0f, 22.0f, 0.0f };
SemaphoreHandle_t stateMutex;

// ===== WS =====
WebSocketsClient ws;

// ===== Helpers de tempo =====
static volatile bool g_time_synced = false;

static void onTimeSync(struct timeval* tv) {
  g_time_synced = true;
}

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

// ISO8601 com milissegundos (tempo local com TZ aplicada)
static void now_iso8601(char out[32]) {
  struct timeval tv; gettimeofday(&tv, nullptr);
  struct tm tm; localtime_r(&tv.tv_sec, &tm);
  snprintf(out, 32, "%04d-%02d-%02dT%02d:%02d:%02d.%03ld",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
           tm.tm_hour, tm.tm_min, tm.tm_sec, tv.tv_usec/1000);
}

// ===== Wi-Fi =====
void setup_wifi() {
  Serial.printf("WiFi>%s conectando...", ssid);
  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) { delay(250); Serial.print("."); }
  Serial.printf(" OK (%s)\n", WiFi.localIP().toString().c_str());
}

// ===== Payload Ditto =====
String montarPayloadDitto(const ACState& s) {
  String topic = String(THING_NS) + "/" + THING_NAME + "/things/twin/commands/modify";
  String p = "{";
  p += "\"topic\":\"" + topic + "\",";
  p += "\"headers\":{\"content-type\":\"application/json\"},";
  p += "\"path\":\"/features\",";
  p += "\"value\":{";
  p +=   "\"status\":{\"properties\":{\"value\":" + String(s.status_ar ? 1 : 0) + "}},";
  p +=   "\"temperatura_ambiente\":{\"properties\":{\"value\":" + String(s.temperatura_ambiente, 2) + "}},";
  p +=   "\"temperatura_alvo\":{\"properties\":{\"value\":" + String(s.temperatura_alvo, 2) + "}},";
  p +=   "\"gasto_energia\":{\"properties\":{\"value\":" + String(s.gasto_energia, 2) + "}}";
  p += "}}";
  return p;
}

static inline void atualizar(ACState& s) {
  if (s.status_ar) s.temperatura_ambiente += alpha * (s.temperatura_alvo - s.temperatura_ambiente);
  else if (s.temperatura_ambiente < 30.0f) s.temperatura_ambiente = fminf(30.0f, s.temperatura_ambiente + beta);
  const int d = s.status_ar ? 1 : 0;
  s.gasto_energia = d * (1.0f + 0.5f * fabsf(s.temperatura_ambiente - s.temperatura_alvo));
}

// --- aplica eventos do Twin (paths comuns da UI e da API) ---
void aplicarEventoTwin(const JsonDocument& doc) {
  const char* topic = doc["topic"] | "";
  const char* path  = doc["path"]  | "";
  if (!strstr(topic, "/things/twin/events/modified")) return;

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

// --- callbacks WS ---
void onWsEvent(WStype_t type, uint8_t* payload, size_t len) {
  switch (type) {
    case WStype_CONNECTED:
      Serial.println("[WS] conectado");
      ws.sendTXT("START-SEND-EVENTS");   // somente Twin
      break;
    case WStype_TEXT: {
      StaticJsonDocument<1024> doc;
      if (!deserializeJson(doc, payload, len))
        aplicarEventoTwin(doc);
    } break;
    case WStype_DISCONNECTED:
      Serial.println("[WS] desconectado");
      break;
    default: break;
  }
}

// ===== TASKS =====
void TaskSim(void*) {
  TickType_t last = xTaskGetTickCount();
  for (;;) {
    if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) {
      ACState s = *((ACState*)&state);
      atualizar(s);
      *((ACState*)&state) = s;
      xSemaphoreGive(stateMutex);
    }
    vTaskDelayUntil(&last, pdMS_TO_TICKS(SIM_PERIOD_MS));
  }
}

void TaskWS(void*) {
  TickType_t last = xTaskGetTickCount();
  ws.begin(DITTO_HOST, DITTO_PORT, "/ws/2");
  ws.setAuthorization(DITTO_USER, DITTO_PASS);
  ws.onEvent(onWsEvent);
  ws.enableHeartbeat(15000, 3000, 2);
  ws.setReconnectInterval(5000);

  for (;;) {
    ws.loop();
    if (xTaskGetTickCount() - last >= pdMS_TO_TICKS(WS_PERIOD_MS)) {
      ACState snap;
      if (xSemaphoreTake(stateMutex, portMAX_DELAY) == pdTRUE) { snap = *((ACState*)&state); xSemaphoreGive(stateMutex); }
      String payload = montarPayloadDitto(snap);

      char ts[32]; now_iso8601(ts);
      ws.sendTXT(payload);                             // envia
      //Serial.printf("%s -> [TX] twin/modify\n", ts);   // loga tempo local ISO8601

      last = xTaskGetTickCount();
    }
    vTaskDelay(pdMS_TO_TICKS(5));
  }
}

// ===== ARDUINO =====
void setup() {
  Serial.begin(115200);
  randomSeed(esp_random());

  setup_wifi();

  // ——— SINCRONIZAÇÃO NTP ———
  configTzTime(TZ_POSIX, NTP1, NTP2, NTP3);
  Serial.print("Sincronizando NTP...");
  bool ok = waitForTimeSync(15000);
  Serial.println(ok ? " ok" : " falhou (seguindo assim mesmo)");

  stateMutex = xSemaphoreCreateMutex();
  xTaskCreatePinnedToCore(TaskSim, "TaskSim", 4096, nullptr, 1, nullptr, 0); // Core 0
  xTaskCreatePinnedToCore(TaskWS,  "TaskWS",  6144, nullptr, 2, nullptr, 1); // Core 1
}

void loop() {}
