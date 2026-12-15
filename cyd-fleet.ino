// cyd-fleet - the 16 Tamagotchis on a Cheap Yellow Display (ESP32-2432S028).
//
// The device reads the compacted Kafka topic demo.egbert.status directly (SASL PLAIN over pinned TLS, read-only
// "reader" login). One partition is one pet, so the newest record of each partition is that pet's current card.
// Touch a tile to see the details of that pet; BACK, < and > in the detail view.
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <time.h>
#include <TFT_eSPI.h>
#include <XPT2046_Bitbang.h>
#include "secrets.h"        // WIFI_SSID, WIFI_PASSWORD, KAFKA_USER, KAFKA_PASSWORD (gitignored)
#include "broker_cert.h"    // the demo broker's public, self-signed certificate
#include "kafka_mini.h"

static const char* BROKER_HOST = "52.8.116.28";
static const int   BROKER_PORT = 9094;
static const char* TOPIC       = "demo.egbert.status";
static const int   PETS        = 16;
static const int   MAX_HEARTS  = 4;
static const uint32_t POLL_MS  = 15000;

// --- shared state: written by the network task, read by the UI ----------------------------------------------------
struct Pet {
  bool have = false;       // a record was seen for this slot
  bool dead = false;       // tombstone (the pet died)
  char name[20] = "";
  char id[40] = "";
  char stage[10] = "";
  char breed[20] = "";
  int generation = 0, hunger = 0, happiness = 0, discipline = 0, weight = 0, poop = 0;
  bool sick = false, asleep = false, lightOn = false;
  long ageTicks = 0;
  char at[32] = "";
  int64_t offset = -1;
  uint32_t ver = 0;        // bumps when the card changes, so the UI redraws only what moved
};
static Pet pets[PETS];
static SemaphoreHandle_t lockPets;
static char statusLine[64] = "starting";
static uint32_t statusVer = 0;
static uint32_t lastOkMs = 0;

// --- tiny flat-JSON field readers (the status card is one flat object) ----------------------------------------------
static const char* jFind(const char* js, const char* key) {
  char pat[32]; snprintf(pat, sizeof pat, "\"%s\":", key);
  const char* p = strstr(js, pat);
  if (!p) return nullptr;
  p += strlen(pat);
  while (*p == ' ') p++;
  return p;
}
static void jStr(const char* js, const char* key, char* out, size_t cap) {
  out[0] = 0;
  const char* p = jFind(js, key);
  if (!p || *p != '"') return;
  p++; size_t n = 0;
  while (*p && *p != '"' && n + 1 < cap) { if (*p == '\\' && p[1]) p++; out[n++] = *p++; }
  out[n] = 0;
}
static long jInt(const char* js, const char* key) { const char* p = jFind(js, key); return p ? atol(p) : 0; }
static bool jBool(const char* js, const char* key) { const char* p = jFind(js, key); return p && *p == 't'; }

static void setStatus(const char* s) {
  xSemaphoreTake(lockPets, portMAX_DELAY);
  strlcpy(statusLine, s, sizeof statusLine); statusVer++; Serial.printf("[status] %s\n", s);
  xSemaphoreGive(lockPets);
}

// --- Kafka callback: one record per partition ------------------------------------------------------------------------
static void onRecord(int part, int64_t offset, const uint8_t* v, int32_t len, void*) {
  if (part < 0 || part >= PETS) return;
  Pet n;
  n.have = true; n.offset = offset;
  if (v == nullptr) {
    n.dead = true;
  } else {
    static char js[900];                       // only the network task runs this, so one shared buffer is fine
    size_t k = min((size_t)len, sizeof js - 1);
    memcpy(js, v, k); js[k] = 0;
    jStr(js, "petId", n.id, sizeof n.id);
    jStr(js, "name", n.name, sizeof n.name);
    jStr(js, "stage", n.stage, sizeof n.stage);
    jStr(js, "breed", n.breed, sizeof n.breed);
    jStr(js, "at", n.at, sizeof n.at);
    n.generation = jInt(js, "generation"); n.hunger = jInt(js, "hunger"); n.happiness = jInt(js, "happiness");
    n.discipline = jInt(js, "discipline"); n.weight = jInt(js, "weight"); n.poop = jInt(js, "poop");
    n.sick = jBool(js, "sick"); n.asleep = jBool(js, "asleep"); n.lightOn = jBool(js, "lightOn");
    n.ageTicks = jInt(js, "ageTicks");
    n.dead = strcmp(n.stage, "DEAD") == 0;
  }
  xSemaphoreTake(lockPets, portMAX_DELAY);
  Pet& o = pets[part];
  bool changed = !o.have || o.offset != n.offset;
  if (v == nullptr) {                          // keep the name of a pet that died, so its tile still says who it was
    strlcpy(n.name, o.name, sizeof n.name); strlcpy(n.id, o.id, sizeof n.id);
  }
  n.ver = o.ver + (changed ? 1 : 0);
  o = n;
  xSemaphoreGive(lockPets);
}

// --- network task (core 0) ----------------------------------------------------------------------------------------------
static bool connectWifi() {
  setStatus("wifi...");
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  for (int i = 0; i < 60 && WiFi.status() != WL_CONNECTED; i++) vTaskDelay(500 / portTICK_PERIOD_MS);
  if (WiFi.status() != WL_CONNECTED) {
    setStatus("no wifi");
    int n = WiFi.scanNetworks();                 // list what the board can see, to spot a name mismatch
    for (int i = 0; i < n; i++) Serial.printf("[scan] \"%s\" ch%d %ddBm\n", WiFi.SSID(i).c_str(), WiFi.channel(i), WiFi.RSSI(i));
    return false;
  }
  Serial.printf("[wifi] connected, ip %s\n", WiFi.localIP().toString().c_str());
  return true;
}
static bool syncClock() {
  if (time(nullptr) > 1700000000) return true;     // the TLS certificate check needs a real date
  setStatus("clock...");
  configTime(0, 0, "pool.ntp.org", "time.google.com");
  for (int i = 0; i < 40 && time(nullptr) < 1700000000; i++) vTaskDelay(250 / portTICK_PERIOD_MS);
  return time(nullptr) > 1700000000;
}
static void pollOnce() {
  WiFiClientSecure tls;
  tls.setCACert(BROKER_CERT);
  setStatus("kafka...");
  if (!tls.connect(BROKER_HOST, BROKER_PORT, 10000)) { setStatus("tls failed"); return; }
  KafkaMini k(tls);
  if (!k.saslPlain(KAFKA_USER, KAFKA_PASSWORD)) { setStatus(k.error()); tls.stop(); return; }
  if (!k.latestPerPartition(TOPIC, PETS, onRecord, nullptr)) { setStatus(k.error()); tls.stop(); return; }
  tls.stop();
  lastOkMs = millis();
  int have = 0; for (int i = 0; i < PETS; i++) if (pets[i].have) have++;
  Serial.printf("[kafka] ok, %d/%d cards, heap %u\n", have, PETS, (unsigned)ESP.getFreeHeap());
  setStatus("live");
}
static void netTask(void*) {
  for (;;) {
    if (WiFi.status() != WL_CONNECTED && !connectWifi()) { vTaskDelay(5000 / portTICK_PERIOD_MS); continue; }
    if (!syncClock()) { setStatus("no clock"); vTaskDelay(5000 / portTICK_PERIOD_MS); continue; }
    pollOnce();
    vTaskDelay(POLL_MS / portTICK_PERIOD_MS);
  }
}

// --- UI (core 1) ----------------------------------------------------------------------------------------------------------
TFT_eSPI tft;
XPT2046_Bitbang touch(32, 39, 25, 33, 320, 240);   // MOSI, MISO, CLK, CS (the touch chip has its own pins)

static const int HEADER_H = 20, TILE_W = 80, TILE_H = 55;
enum Mode { GRID, DETAIL };
static Mode mode = GRID;
static int sel = 0;
static uint32_t drawnVer[PETS];
static uint32_t drawnStatusVer = 0;
static bool needFull = true;

static uint16_t C(uint8_t r, uint8_t g, uint8_t b) { return tft.color565(r, g, b); }

static uint16_t tileColour(const Pet& p) {
  if (!p.have) return C(40, 40, 40);
  if (p.dead) return C(70, 70, 70);
  if (p.sick) return C(190, 40, 40);
  if (p.asleep) return C(40, 60, 140);
  if (p.hunger <= 1 || p.happiness <= 1) return C(210, 130, 20);
  return C(30, 140, 70);
}
static const char* moodWord(const Pet& p) {
  if (!p.have) return "no data";
  if (p.dead) return "died";
  if (p.sick) return "sick";
  if (p.asleep) return "asleep";
  if (p.hunger <= 1 && p.happiness <= 1) return "needy";
  if (p.hunger <= 1) return "hungry";
  if (p.happiness <= 1) return "sad";
  return "fine";
}
static void bar(int x, int y, int v, uint16_t on, uint16_t off) {
  for (int i = 0; i < MAX_HEARTS; i++) tft.fillRect(x + i * 9, y, 7, 7, i < v ? on : off);
}

static void drawHeader() {
  char line[64]; int alive = 0;
  xSemaphoreTake(lockPets, portMAX_DELAY);
  for (int i = 0; i < PETS; i++) if (pets[i].have && !pets[i].dead) alive++;
  char st[64]; strlcpy(st, statusLine, sizeof st); drawnStatusVer = statusVer;
  xSemaphoreGive(lockPets);
  tft.fillRect(0, 0, 320, HEADER_H, TFT_BLACK);
  tft.setTextColor(TFT_WHITE, TFT_BLACK); tft.setTextDatum(TL_DATUM);
  snprintf(line, sizeof line, "Tamagotchis  %d/%d alive", alive, PETS);
  tft.drawString(line, 4, 2, 2);
  tft.setTextDatum(TR_DATUM);
  tft.setTextColor(strcmp(st, "live") == 0 ? TFT_GREEN : TFT_YELLOW, TFT_BLACK);
  tft.drawString(st, 316, 2, 2);
}

static void drawTile(int i) {
  Pet p;
  xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[i]; xSemaphoreGive(lockPets);
  int x = (i % 4) * TILE_W, y = HEADER_H + (i / 4) * TILE_H;
  uint16_t bg = tileColour(p);
  tft.fillRoundRect(x + 2, y + 2, TILE_W - 4, TILE_H - 4, 5, bg);
  tft.setTextColor(TFT_WHITE, bg); tft.setTextDatum(TL_DATUM);
  char nm[12]; strlcpy(nm, p.have ? p.name : "-", sizeof nm);
  tft.drawString(nm, x + 6, y + 6, 2);
  tft.drawString(p.have && !p.dead ? p.stage : moodWord(p), x + 6, y + 24, 1);
  if (p.have && !p.dead) {
    tft.drawString(moodWord(p), x + 6, y + 34, 1);
    bar(x + 6, y + 44, p.hunger, TFT_WHITE, C(0, 0, 0));
    // happiness is drawn at the right so the two read as a pair
    bar(x + TILE_W - 6 - (MAX_HEARTS * 9 - 2), y + 44, p.happiness, C(255, 220, 80), C(0, 0, 0));
  }
  drawnVer[i] = p.ver;
}

static void drawGrid() {
  if (needFull) { tft.fillScreen(TFT_BLACK); needFull = false; for (int i = 0; i < PETS; i++) drawnVer[i] = 0xFFFFFFFF; drawHeader(); }
  for (int i = 0; i < PETS; i++) {
    uint32_t v; xSemaphoreTake(lockPets, portMAX_DELAY); v = pets[i].ver; xSemaphoreGive(lockPets);
    if (v != drawnVer[i]) drawTile(i);
  }
  uint32_t sv; xSemaphoreTake(lockPets, portMAX_DELAY); sv = statusVer; xSemaphoreGive(lockPets);
  if (sv != drawnStatusVer) drawHeader();
}

static void button(int x, int w, const char* label) {
  tft.fillRoundRect(x, 200, w, 36, 6, C(60, 60, 70));
  tft.setTextColor(TFT_WHITE, C(60, 60, 70)); tft.setTextDatum(MC_DATUM);
  tft.drawString(label, x + w / 2, 218, 2);
}
static void row(int y, const char* k, const char* v, uint16_t bg) {
  tft.setTextDatum(TL_DATUM);
  tft.setTextColor(C(200, 200, 200), bg); tft.drawString(k, 10, y, 2);
  tft.setTextColor(TFT_WHITE, bg);        tft.drawString(v, 120, y, 2);
}
static void drawDetail() {
  Pet p;
  xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[sel]; xSemaphoreGive(lockPets);
  uint16_t bg = tileColour(p);
  tft.fillScreen(bg);
  tft.setTextColor(TFT_WHITE, bg); tft.setTextDatum(TL_DATUM);
  char t[48]; snprintf(t, sizeof t, "%s  (slot %d)", p.have ? p.name : "no data", sel);
  tft.drawString(t, 10, 8, 4);
  if (p.have) {
    char v[48];
    row(42, "state", p.dead ? "died" : moodWord(p), bg);
    snprintf(v, sizeof v, "%s%s%s", p.stage, p.breed[0] ? ", " : "", p.breed); row(60, "stage", v, bg);
    snprintf(v, sizeof v, "%d", p.generation); row(78, "generation", v, bg);
    snprintf(v, sizeof v, "%d / %d", p.hunger, MAX_HEARTS); row(96, "hunger", v, bg);
    snprintf(v, sizeof v, "%d / %d", p.happiness, MAX_HEARTS); row(114, "happiness", v, bg);
    snprintf(v, sizeof v, "disc %d  weight %d  poop %d", p.discipline, p.weight, p.poop); row(132, "care", v, bg);
    snprintf(v, sizeof v, "%s%s%s", p.sick ? "sick " : "", p.asleep ? "asleep " : "", p.lightOn ? "light on" : "light off"); row(150, "flags", v, bg);
    snprintf(v, sizeof v, "%ld ticks", p.ageTicks); row(168, "age", v, bg);
    char hhmmss[10] = ""; if (strlen(p.at) >= 19) { memcpy(hhmmss, p.at + 11, 8); hhmmss[8] = 0; }
    snprintf(v, sizeof v, "%s UTC", hhmmss); row(186, "updated", v, bg);
  }
  button(8, 90, "<");
  button(115, 90, "BACK");
  button(222, 90, ">");
  drawnVer[sel] = p.ver;
}

static bool touchDown = false;
static void handleTouch() {
  TouchPoint t = touch.getTouch();
  bool down = t.zRaw > 200;
  if (down && !touchDown) {                     // act on the press, once
    int x = t.x, y = t.y;
    if (mode == GRID) {
      if (y >= HEADER_H) {
        int col = constrain(x / TILE_W, 0, 3), r = constrain((y - HEADER_H) / TILE_H, 0, 3);
        sel = r * 4 + col; mode = DETAIL; drawDetail();
      }
    } else if (y >= 195) {
      if (x < 105) { sel = (sel + PETS - 1) % PETS; drawDetail(); }
      else if (x > 212) { sel = (sel + 1) % PETS; drawDetail(); }
      else { mode = GRID; needFull = true; }
    }
  }
  touchDown = down;
}

void setup() {
  Serial.begin(115200);
  lockPets = xSemaphoreCreateMutex();
  tft.init();
#ifdef CYD_INVERT
  tft.invertDisplay(1);
#endif
  tft.setRotation(1);
  tft.fillScreen(TFT_BLACK);
  pinMode(21, OUTPUT); digitalWrite(21, HIGH);   // backlight
  touch.begin();
  xTaskCreatePinnedToCore(netTask, "net", 20000, nullptr, 1, nullptr, 0);
}

void loop() {
  handleTouch();
  if (mode == GRID) drawGrid();
  else {
    uint32_t v; xSemaphoreTake(lockPets, portMAX_DELAY); v = pets[sel].ver; xSemaphoreGive(lockPets);
    if (v != drawnVer[sel]) drawDetail();
  }
  delay(30);
}
