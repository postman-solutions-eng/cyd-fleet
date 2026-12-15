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

enum Mood { M_NODATA, M_DEAD, M_SICK, M_ASLEEP, M_NEEDY, M_FINE };
enum Mode { GRID, DETAIL, GAME };
enum AnimKind { A_NONE, A_FEED, A_CLEAN, A_HEAL, A_WAKE, A_SCOLD };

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

// a care action the user tapped, waiting for the network task to send it
struct Action { bool pending = false; bool busy = false; int slot = 0; char petId[40] = ""; char action[12] = ""; char action2[12] = ""; };
static Action act;
static char toastText[48] = ""; static uint32_t toastUntil = 0, toastVer = 0;
static void setToast(const char* m) {
  xSemaphoreTake(lockPets, portMAX_DELAY);
  strlcpy(toastText, m, sizeof toastText); toastUntil = millis() + 3500; toastVer++;
  xSemaphoreGive(lockPets);
}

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
  setenv("TZ", "CET-1CEST,M3.5.0,M10.5.0/3", 1); tzset();     // local time for the display (Vienna); the care messages use UTC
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
// Sends one care message the way Carebert does: key = pet id, partition = slot, JSON as in the care contract.
static bool sendCare(const Action& a, char* why, size_t whyCap) {
  WiFiClientSecure tls;
  tls.setCACert(BROKER_CERT);
  if (!tls.connect(BROKER_HOST, BROKER_PORT, 10000)) { strlcpy(why, "no connection", whyCap); return false; }
  KafkaMini k(tls);
  if (!k.saslPlain(KAFKA_WRITER_USER, KAFKA_WRITER_PASSWORD)) { strlcpy(why, k.error(), whyCap); tls.stop(); return false; }
  time_t now = time(nullptr); struct tm tmv; gmtime_r(&now, &tmv);
  char at[32]; strftime(at, sizeof at, "%Y-%m-%dT%H:%M:%S.000Z", &tmv);
  bool ok = true;
  for (int n = 0; n < 2 && ok; n++) {
    const char* what = n == 0 ? a.action : a.action2;
    if (!what[0]) continue;
    char json[360];
    snprintf(json, sizeof json,
      "{\"actionId\":\"cyd-%lu-%08lx\",\"action\":\"%s\",\"petId\":\"%s\",\"reason\":\"touched on the Cheap Yellow Display\",\"by\":\"CYD\",\"at\":\"%s\"}",
      (unsigned long)now, (unsigned long)esp_random(), what, a.petId, at);
    ok = k.produce("demo.carebert.care", a.slot, a.petId, json, (int64_t)now * 1000);
    if (!ok) strlcpy(why, k.error(), whyCap);
  }
  tls.stop();
  return ok;
}
static void netTask(void*) {
  uint32_t nextPoll = 0;
  for (;;) {
    if (WiFi.status() != WL_CONNECTED && !connectWifi()) { vTaskDelay(5000 / portTICK_PERIOD_MS); continue; }
    if (!syncClock()) { setStatus("no clock"); vTaskDelay(5000 / portTICK_PERIOD_MS); continue; }
    Action a; bool have = false;
    xSemaphoreTake(lockPets, portMAX_DELAY);
    if (act.pending) { a = act; act.pending = false; have = true; }
    xSemaphoreGive(lockPets);
    if (have) {
      char why[40] = "";
      bool ok = sendCare(a, why, sizeof why);
      char msg[48]; if (ok) snprintf(msg, sizeof msg, a.action2[0] ? "sent: %s + %s" : "sent: %s", a.action, a.action2); else snprintf(msg, sizeof msg, "failed: %s", why);
      Serial.printf("[care] %s %s -> %s\n", a.action, a.petId, ok ? "ok" : why);
      setToast(msg);
      xSemaphoreTake(lockPets, portMAX_DELAY); act.busy = false; xSemaphoreGive(lockPets);
      nextPoll = millis() + 2500;                    // look again soon: the pet answers within a second or two
    }
    if ((int32_t)(millis() - nextPoll) >= 0) { pollOnce(); nextPoll = millis() + POLL_MS; }
    vTaskDelay(100 / portTICK_PERIOD_MS);
  }
}

// --- UI (core 1) ----------------------------------------------------------------------------------------------------------
// Everything is drawn from primitives into small sprites (no flicker, no image files): each pet is a pastel blob with
// its own colour and ears, a face that follows its mood, and a little animation (bobbing and blinking).
#define RGB(r, g, b) ((uint16_t)((((r) & 0xF8) << 8) | (((g) & 0xFC) << 3) | ((b) >> 3)))
static const uint16_t BG    = RGB(45, 32, 66);
static const uint16_t INK   = RGB(58, 36, 76);
static const uint16_t WHITE = RGB(255, 255, 255);
static const uint16_t PINK  = RGB(255, 120, 160);
static const uint16_t BLUSH = RGB(255, 150, 170);
static const uint16_t COOKIE = RGB(240, 150, 60);
static const uint16_t EMPTY = RGB(235, 220, 230);
static const uint16_t PETCOL[8] = {
  RGB(255, 190, 150), RGB(255, 226, 140), RGB(160, 225, 180), RGB(150, 205, 245),
  RGB(205, 175, 245), RGB(250, 170, 200), RGB(205, 230, 140), RGB(255, 165, 150) };

TFT_eSPI tft;
TFT_eSprite tileSpr(&tft);
TFT_eSprite faceSpr(&tft);
XPT2046_Bitbang touch(32, 39, 25, 33, 320, 240);   // MOSI, MISO, CLK, CS (the touch chip has its own pins)

static const int HEADER_H = 22, TILE_W = 80, TILE_H = 54;
static Mode mode = GRID;
static int sel = 0;
static uint32_t drawnVer[PETS];
static uint32_t drawnStatusVer = 0;
static bool needFull = true;

static Mood moodOf(const Pet& p) {
  if (!p.have) return M_NODATA;
  if (p.dead) return M_DEAD;
  if (p.sick) return M_SICK;
  if (p.asleep) return M_ASLEEP;
  if (p.hunger <= 1 || p.happiness <= 1) return M_NEEDY;
  return M_FINE;
}
static uint16_t moodBg(Mood m) {
  switch (m) {
    case M_FINE:   return RGB(175, 228, 195);
    case M_ASLEEP: return RGB(196, 196, 238);
    case M_NEEDY:  return RGB(252, 208, 160);
    case M_SICK:   return RGB(246, 172, 172);
    case M_DEAD:   return RGB(205, 205, 212);
    default:       return RGB(80, 66, 104);
  }
}
static const char* moodWord(const Pet& p) {
  switch (moodOf(p)) {
    case M_NODATA: return "no data";
    case M_DEAD:   return "gone to heaven";
    case M_SICK:   return "feels sick";
    case M_ASLEEP: return "sleeping";
    case M_NEEDY:
      if (p.hunger <= 1 && p.happiness <= 1) return "needs love";
      return p.hunger <= 1 ? "hungry" : "sad";
    default:       return "happy";
  }
}

static void heart(TFT_eSprite& s, int x, int y, int r, uint16_t c) {   // x = centre, y = top
  s.fillCircle(x - r, y + r, r, c);
  s.fillCircle(x + r, y + r, r, c);
  s.fillTriangle(x - 2 * r, y + r + 1, x + 2 * r, y + r + 1, x, y + 4 * r, c);
}

static void curve(TFT_eSprite& s, int cx, int y, int w, int depth, bool smile, uint16_t c) {   // mouth
  for (int t = -w; t <= w; t++) {
    float u = (float)t / w, k = 1.0f - u * u;
    int yy = smile ? y + (int)(k * depth) : y + depth - (int)(k * depth);
    s.fillCircle(cx + t, yy, 1, c);
  }
}

static void ears(TFT_eSprite& s, int cx, int cy, int R, int slot, uint16_t col) {
  switch (slot & 3) {
    case 0: // pointy ears
      s.fillTriangle(cx - R, cy - R / 3, cx - R / 3, cy - R + 1, cx - R + 1, cy - R - R / 2, col);
      s.fillTriangle(cx + R, cy - R / 3, cx + R / 3, cy - R + 1, cx + R - 1, cy - R - R / 2, col);
      break;
    case 1: // antenna with a bobble
      s.drawFastVLine(cx, cy - R - R / 2, R / 2 + 2, INK);
      s.fillCircle(cx, cy - R - R / 2, max(2, R / 7), PINK);
      break;
    case 2: // round bear ears
      s.fillCircle(cx - R * 2 / 3, cy - R + 1, R / 3, col);
      s.fillCircle(cx + R * 2 / 3, cy - R + 1, R / 3, col);
      break;
    default: // a little leaf
      s.fillEllipse(cx - 2, cy - R - R / 4, R / 5 + 1, R / 3, RGB(120, 200, 120));
      s.fillEllipse(cx + 3, cy - R - R / 5, R / 5, R / 4, RGB(150, 220, 140));
      break;
  }
}

static void poopIcon(TFT_eSprite& s, int x, int y, int u) {
  uint16_t b = RGB(140, 92, 56);
  s.fillCircle(x, y, u + 1, b); s.fillCircle(x, y - u, u, b); s.fillCircle(x, y - 2 * u + 1, max(1, u - 1), b);
  s.fillCircle(x - u / 2, y - u + 1, 1, WHITE); s.fillCircle(x + u / 2, y - u + 1, 1, WHITE);
}

// Draws one pet centred at (cx, cy). r is the radius of a full-grown pet. frame (0..3) drives bobbing and blinking.
static void drawPet(TFT_eSprite& s, int cx, int cy, int r, const Pet& p, int slot, int frame) {
  if (!p.have) {                                    // empty slot: a dotted question mark
    s.drawCircle(cx, cy, r, RGB(150, 130, 175)); s.drawCircle(cx, cy, r - 1, RGB(150, 130, 175));
    s.setTextColor(RGB(190, 170, 215)); s.setTextDatum(MC_DATUM); s.drawString("?", cx, cy, 4);
    return;
  }
  uint16_t col = PETCOL[slot & 7];
  bool egg = strcmp(p.stage, "EGG") == 0;
  int bob = (!p.asleep && (frame == 1 || frame == 3)) ? -2 : 0;

  if (p.dead) {                                      // a small ghost, floating
    int fl = (frame & 1) ? -2 : 1; int R = r * 9 / 10; int y = cy + fl - 2;
    uint16_t g = RGB(246, 246, 255);
    s.fillCircle(cx, y, R, g); s.fillRect(cx - R, y, 2 * R + 1, R - 1, g);
    for (int k = -1; k <= 1; k++) s.fillCircle(cx + k * (2 * R / 3), y + R - 2, R / 3, g);
    int ex = R * 2 / 5, ey = y - R / 5, e = max(2, R / 6);
    for (int sgn = -1; sgn <= 1; sgn += 2) {
      s.drawLine(cx + sgn * ex - e, ey - e, cx + sgn * ex + e, ey + e, INK);
      s.drawLine(cx + sgn * ex - e, ey + e, cx + sgn * ex + e, ey - e, INK);
    }
    s.drawCircle(cx, y + R / 2, max(2, R / 7), INK);
    s.drawEllipse(cx, y - R - 3, R / 2, max(2, R / 6), RGB(255, 220, 90));
    return;
  }
  if (egg) {                                         // a speckled egg that wobbles
    int wob = (frame == 1) ? -2 : (frame == 3 ? 2 : 0);
    s.fillEllipse(cx + wob, cy, r * 3 / 4, r, RGB(255, 250, 238));
    s.fillCircle(cx + wob - r / 4, cy - r / 4, max(2, r / 6), col);
    s.fillCircle(cx + wob + r / 4, cy + r / 6, max(2, r / 5), col);
    s.fillCircle(cx + wob - r / 6, cy + r / 2, max(1, r / 7), col);
    return;
  }

  int R = r;
  if (!strcmp(p.stage, "BABY")) R = r * 65 / 100;
  else if (!strcmp(p.stage, "CHILD")) R = r * 80 / 100;
  else if (!strcmp(p.stage, "TEEN")) R = r * 90 / 100;
  int y = cy + (r - R) * 2 / 3 + bob;                // smaller pets sit lower, bigger ones are centred
  uint16_t body = p.sick ? RGB(196, 226, 150) : col;

  ears(s, cx, y, R, slot, body);
  s.fillEllipse(cx - R / 2, y + R, R / 3 + 1, R / 5 + 1, body);      // feet
  s.fillEllipse(cx + R / 2, y + R, R / 3 + 1, R / 5 + 1, body);
  s.fillEllipse(cx, y, R, R * 9 / 10, body);                         // body
  s.fillEllipse(cx - R / 3, y - R / 2, R / 5, R / 8, (uint16_t)(body | 0x7BEF));

  int ex = R * 2 / 5, ey = y - R / 8, er = max(2, R / 6);
  bool closed = p.asleep || frame == 3;
  for (int sgn = -1; sgn <= 1; sgn += 2) {
    int x = cx + sgn * ex;
    if (p.sick) { s.drawLine(x - er, ey - 1, x + er, ey + 1, INK); s.drawLine(x - er, ey, x + er, ey + 2, INK); }
    else if (closed) { s.fillRect(x - er, ey, 2 * er + 1, 2, INK); s.drawPixel(x - er, ey - 1, INK); s.drawPixel(x + er, ey - 1, INK); }
    else { s.fillCircle(x, ey, er, INK); s.fillCircle(x - er / 3, ey - er / 3, max(1, er / 3), WHITE); }
    if (!p.sick) s.fillCircle(x + sgn * (er + 1), ey + er * 2, max(2, R / 8), BLUSH);   // blush
  }
  if (!strcmp(p.stage, "SENIOR")) {                  // tiny round glasses
    for (int sgn = -1; sgn <= 1; sgn += 2) s.drawCircle(cx + sgn * ex, ey, er + 3, INK);
    s.drawFastHLine(cx - ex + er + 3, ey, 2 * ex - 2 * er - 6, INK);
  }

  int my = y + R * 2 / 5, mw = max(3, R / 4), dp = max(2, R / 6);
  if (p.asleep) s.fillRect(cx - 1, my, 3, 2, INK);
  else if (p.hunger <= 1) { s.fillCircle(cx, my + 1, max(2, R / 7), INK); s.fillCircle(cx, my + 2, max(1, R / 11), PINK); }
  else if (p.happiness >= 3) curve(s, cx, my - 1, mw, dp, true, INK);
  else if (p.happiness == 2) s.fillRect(cx - mw / 2, my, mw, 2, INK);
  else curve(s, cx, my, mw, dp, false, INK);

  if (p.sick) { s.fillCircle(cx + R, y - R / 2 + (frame & 1), 2, RGB(120, 190, 255)); s.fillTriangle(cx + R - 2, y - R / 2, cx + R + 2, y - R / 2, cx + R, y - R / 2 - 4, RGB(120, 190, 255)); }
  if (p.asleep) {                                    // drifting z's
    s.setTextColor(INK); s.setTextDatum(TL_DATUM);
    s.drawString("z", cx + R - 2, y - R + 2 - (frame & 3) * 2, 2);
    s.drawString("z", cx + R + 5, y - R - 8 - (frame & 3) * 2, 1);
  }
  if (p.poop > 0) poopIcon(s, cx + R, y + R, max(2, R / 7));
}

static void header() {
  int alive = 0; char st[64];
  xSemaphoreTake(lockPets, portMAX_DELAY);
  for (int i = 0; i < PETS; i++) if (pets[i].have && !pets[i].dead) alive++;
  strlcpy(st, statusLine, sizeof st); drawnStatusVer = statusVer;
  xSemaphoreGive(lockPets);
  tft.fillRect(0, 0, 320, HEADER_H, BG);
  tft.fillCircle(11, 9, 3, PINK); tft.fillCircle(17, 9, 3, PINK); tft.fillTriangle(8, 11, 20, 11, 14, 19, PINK);
  char line[48]; snprintf(line, sizeof line, "Tamagotchis  %d/%d alive", alive, PETS);
  tft.setTextColor(RGB(255, 225, 235), BG); tft.setTextDatum(TL_DATUM); tft.drawString(line, 28, 3, 2);
  bool live = strcmp(st, "live") == 0;
  tft.setTextColor(live ? RGB(150, 235, 180) : RGB(255, 220, 120), BG); tft.setTextDatum(TR_DATUM);
  tft.drawString(live ? "live" : st, 316, 3, 2);
}

static void drawTile(int i, int frame) {
  Pet p; xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[i]; xSemaphoreGive(lockPets);
  int w = TILE_W - 4, h = TILE_H - 4;
  Mood m = moodOf(p);
  tileSpr.fillSprite(BG);
  tileSpr.fillRoundRect(0, 0, w, h, 9, moodBg(m));
  tileSpr.setTextColor(INK); tileSpr.setTextDatum(TL_DATUM);
  char nm[14]; strlcpy(nm, p.have ? p.name : "-", sizeof nm);
  tileSpr.drawString(nm, 5, 3, 1);
  drawPet(tileSpr, 19, 33, 12, p, i, frame);
  if (p.have && !p.dead) {
    for (int k = 0; k < MAX_HEARTS; k++) heart(tileSpr, 46 + k * 9, 14, 2, k < p.happiness ? PINK : EMPTY);
    for (int k = 0; k < MAX_HEARTS; k++) tileSpr.fillCircle(46 + k * 9, 31, 3, k < p.hunger ? COOKIE : EMPTY);
  }
  tileSpr.setTextColor(INK); tileSpr.setTextDatum(TL_DATUM);
  if (!p.have || p.dead) tileSpr.drawString(moodWord(p), 38, 22, 1);
  else tileSpr.drawString(moodWord(p), 38, 39, 1);
  tileSpr.pushSprite((i % 4) * TILE_W + 2, HEADER_H + (i / 4) * TILE_H + 2);
  drawnVer[i] = p.ver;
}

static void drawGrid(int frame, bool frameChanged) {
  if (needFull) { tft.fillScreen(BG); needFull = false; for (int i = 0; i < PETS; i++) drawnVer[i] = 0xFFFFFFFF; header(); frameChanged = true; }
  for (int i = 0; i < PETS; i++) {
    uint32_t v; xSemaphoreTake(lockPets, portMAX_DELAY); v = pets[i].ver; xSemaphoreGive(lockPets);
    if (frameChanged || v != drawnVer[i]) drawTile(i, frame);
  }
  uint32_t sv; xSemaphoreTake(lockPets, portMAX_DELAY); sv = statusVer; xSemaphoreGive(lockPets);
  if (sv != drawnStatusVer) header();
}

static void navButton(int x, int w, int kind) {
  uint16_t b = RGB(255, 255, 255);
  tft.fillRoundRect(x, 212, w, 26, 10, b); tft.drawRoundRect(x, 212, w, 26, 10, INK);
  int cx = x + w / 2, cy = 225;
  if (kind == 0) tft.fillTriangle(cx + 6, cy - 8, cx + 6, cy + 8, cx - 7, cy, PINK);
  else if (kind == 2) tft.fillTriangle(cx - 6, cy - 8, cx - 6, cy + 8, cx + 7, cy, PINK);
  else { tft.setTextColor(INK, b); tft.setTextDatum(MC_DATUM); tft.drawString("back", cx, cy, 2); }
}
static void pill(int x, int y, const char* t, uint16_t c) {
  int w = strlen(t) * 6 + 14;
  tft.fillRoundRect(x, y, w, 16, 8, c); tft.setTextColor(INK, c); tft.setTextDatum(MC_DATUM); tft.drawString(t, x + w / 2, y + 8, 1);
}
static void heartOnScreen(int x, int y) {
  tft.fillCircle(x - 2, y + 2, 2, PINK); tft.fillCircle(x + 2, y + 2, 2, PINK); tft.fillTriangle(x - 4, y + 3, x + 4, y + 3, x, y + 8, PINK);
}
static void bigHeart(int x, int y, uint16_t c) {                   // directly on the screen, radius 5
  tft.fillCircle(x - 5, y + 5, 5, c); tft.fillCircle(x + 5, y + 5, 5, c); tft.fillTriangle(x - 9, y + 7, x + 9, y + 7, x, y + 19, c);
}

// The five care buttons of the detail view. A sleeping pet refuses everything except the lights, so only "wake" is live then.
struct CareBtn { const char* label; const char* action; uint16_t colour; };
static const int CARE_N = 6;
static const CareBtn CARE[CARE_N] = {
  { "feed",  "feed",      RGB(255, 196, 120) },
  { "play",  "play",      RGB(255, 170, 200) },   // opens the game
  { "clean", "clean",     RGB(160, 215, 250) },
  { "heal",  "medicine",  RGB(170, 235, 190) },
  { "wake",  "lights_on", RGB(255, 235, 120) },
  { "scold", "scold",     RGB(255, 150, 140) } };
static const int CARE_Y = 180, CARE_H = 28;
static void careButtons(const Pet& p) {
  bool live = p.have && !p.dead;
  for (int i = 0; i < CARE_N; i++) {
    bool usable = live && (i == 4 || !p.asleep);
    int x = 3 + i * 53;
    uint16_t c = usable ? CARE[i].colour : RGB(225, 225, 230);
    tft.fillRoundRect(x, CARE_Y, 50, CARE_H, 9, c);
    tft.drawRoundRect(x, CARE_Y, 50, CARE_H, 9, (i == 4 && p.asleep) ? PINK : INK);
    tft.setTextColor(usable ? INK : RGB(150, 150, 160), c); tft.setTextDatum(MC_DATUM);
    tft.drawString(CARE[i].label, x + 25, CARE_Y + CARE_H / 2, 2);
  }
}


static time_t epochFromIso(const char* iso) {                       // "2026-12-15T16:04:02.016Z" (UTC) -> epoch seconds
  int Y, M, D, h, m, sec;
  if (!iso || sscanf(iso, "%d-%d-%dT%d:%d:%d", &Y, &M, &D, &h, &m, &sec) != 6) return 0;
  Y -= M <= 2; int era = (Y >= 0 ? Y : Y - 399) / 400; unsigned yoe = Y - era * 400;
  unsigned doy = (153 * (M + (M > 2 ? -3 : 9)) + 2) / 5 + D - 1, doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  long days = (long)era * 146097 + (long)doe - 719468;
  return (time_t)(days * 86400L + h * 3600L + m * 60L + sec);
}
static void drawUpdatedLine(const Pet& p, uint16_t bg) {
  tft.fillRect(130, 160, 190, 12, bg);
  if (!p.have || !p.at[0]) return;
  time_t ev = epochFromIso(p.at), now = time(nullptr);
  char t[48] = "";
  if (ev > 0 && now > 1700000000) {
    struct tm lt; localtime_r(&ev, &lt);
    long d = (long)(now - ev); if (d < 0) d = 0;
    char ago[20];
    if (d < 90) snprintf(ago, sizeof ago, "just now");
    else if (d < 5400) snprintf(ago, sizeof ago, "%ld min ago", (d + 30) / 60);
    else snprintf(ago, sizeof ago, "%ld h ago", (d + 1800) / 3600);
    snprintf(t, sizeof t, "updated %02d:%02d  (%s)", lt.tm_hour, lt.tm_min, ago);
  } else snprintf(t, sizeof t, "updated %.8s UTC", p.at + 11);
  tft.setTextColor(INK, bg); tft.setTextDatum(TL_DATUM); tft.drawString(t, 134, 162, 1);
}

static uint32_t drawnToastVer = 0;
static void drawDetailStatic() {
  Pet p; char toast[48]; bool toastOn;
  xSemaphoreTake(lockPets, portMAX_DELAY);
  p = pets[sel]; strlcpy(toast, toastText, sizeof toast); toastOn = (int32_t)(toastUntil - millis()) > 0; drawnToastVer = toastVer;
  xSemaphoreGive(lockPets);
  uint16_t bg = moodBg(moodOf(p));
  tft.fillScreen(bg);
  tft.setTextColor(INK, bg); tft.setTextDatum(TL_DATUM);
  tft.drawString(p.have ? p.name : "no data yet", 12, 6, 4);
  char t[64]; snprintf(t, sizeof t, "#%d", sel); tft.setTextDatum(TR_DATUM); tft.drawString(t, 310, 10, 2);
  tft.setTextDatum(TL_DATUM);
  if (p.have) {
    snprintf(t, sizeof t, "%s%s%s  -  generation %d", p.dead ? "ghost" : p.stage, p.breed[0] ? ", " : "", p.breed, p.generation);
    tft.drawString(t, 12, 34, 2);
    if (!p.dead) {
      tft.drawString("happiness", 134, 54, 2);
      for (int k = 0; k < MAX_HEARTS; k++) bigHeart(142 + k * 24, 72, k < p.happiness ? PINK : EMPTY);
      tft.drawString("hunger", 134, 96, 2);
      for (int k = 0; k < MAX_HEARTS; k++) tft.fillCircle(144 + k * 24, 128, 8, k < p.hunger ? COOKIE : EMPTY);
      if (toastOn) pill(134, 142, toast, RGB(255, 255, 255));
      else {
        int x = 134;
        pill(x, 142, p.asleep ? "asleep" : "awake", RGB(255, 255, 255)); x += (p.asleep ? 6 : 5) * 6 + 20;
        pill(x, 142, p.sick ? "sick" : "healthy", p.sick ? RGB(255, 190, 190) : RGB(255, 255, 255)); x += (p.sick ? 4 : 7) * 6 + 20;
        pill(x, 142, p.lightOn ? "light on" : "light off", RGB(255, 255, 255));
      }
    } else {
      tft.drawString("this pet has died", 134, 80, 2);
      tft.drawString("Carebert will ask for a", 134, 104, 1);
      tft.drawString("new egg in a while.", 134, 116, 1);
      if (toastOn) pill(134, 142, toast, RGB(255, 255, 255));
    }
    snprintf(t, sizeof t, "discipline %d   weight %d   poop %d   age %ld", p.discipline, p.weight, p.poop, p.ageTicks);
    tft.setTextColor(INK, bg); tft.setTextDatum(TL_DATUM); tft.drawString(t, 6, 172, 1);   // below the face sprite (it ends at y=172)
    drawUpdatedLine(p, bg);
  }
  careButtons(p);
  navButton(8, 90, 0); navButton(115, 90, 1); navButton(222, 90, 2);
  drawnVer[sel] = p.ver;
}
// --- action animations: played on the pet's face for a moment after feed, clean, heal and wake ---------------------------------
static AnimKind animKind = A_NONE;
static uint32_t animStart = 0;
static const uint32_t ANIM_MS = 1900;
static void startAnim(AnimKind k) { animKind = k; animStart = millis(); }
static bool animRunning() { return animKind != A_NONE && (int32_t)(millis() - animStart) < (int32_t)ANIM_MS; }

static void star(TFT_eSprite& s, int x, int y, int r, uint16_t c) {
  int w = max(1, r / 4);
  s.fillTriangle(x, y - r, x - w, y, x + w, y, c); s.fillTriangle(x, y + r, x - w, y, x + w, y, c);
  s.fillTriangle(x - r, y, x, y - w, x, y + w, c); s.fillTriangle(x + r, y, x, y - w, x, y + w, c);
}
// What the pet itself looks like during the animation: it reacts a moment before Kafka confirms.
static void animPet(Pet& p, float t, uint32_t now) {
  switch (animKind) {
    case A_FEED:  p.asleep = false; if (t < 0.45f) p.hunger = 1; else { p.happiness = max(p.happiness, 3); p.hunger = ((now / 130) & 1) ? 1 : 3; } break;
    case A_CLEAN: if (t > 0.45f) p.poop = 0; break;
    case A_HEAL:  if (t > 0.5f) p.sick = false; break;
    case A_WAKE:  if (t > 0.25f) p.asleep = false; break;
    case A_SCOLD: p.asleep = false; p.hunger = max(p.hunger, 2); if (t > 0.2f) p.happiness = min(p.happiness, 1); break;
    default: break;
  }
}
static void animBack(TFT_eSprite& s, float t, uint32_t now) {        // drawn behind the pet
  if (animKind != A_WAKE) return;
  float k = sinf(t * 3.14159f);
  for (int i = 0; i < 12; i++) {
    float ang = (i * 30 + t * 70) * 0.0174533f;
    int r0 = 44, r1 = 44 + (int)(16 * k);
    s.drawLine(55 + (int)(cosf(ang) * r0), 58 + (int)(sinf(ang) * r0), 55 + (int)(cosf(ang) * r1), 58 + (int)(sinf(ang) * r1), RGB(255, 225, 90));
  }
  s.drawCircle(55, 58, 40 + (int)(t * 16), RGB(255, 235, 150));
}
static void animFront(TFT_eSprite& s, float t, uint32_t now) {       // drawn on top of the pet
  switch (animKind) {
    case A_FEED:
      if (t < 0.45f) {                                                  // a cookie flies into the mouth
        float k = t / 0.45f; int x = 100 - (int)(45 * k), y = 10 + (int)(62 * k);
        s.fillCircle(x, y, 8, COOKIE); s.fillCircle(x - 3, y - 2, 1, RGB(110, 60, 30)); s.fillCircle(x + 2, y + 3, 1, RGB(110, 60, 30)); s.fillCircle(x + 3, y - 3, 1, RGB(110, 60, 30));
      } else {                                                          // crumbs fall, hearts rise
        float u = (t - 0.45f) / 0.55f;
        for (int i = 0; i < 5; i++) s.fillCircle(42 + i * 7, 80 + (int)(u * (26 + i * 4)), 1 + (i & 1), COOKIE);
        for (int i = 0; i < 2; i++) heart(s, 24 + i * 62, 40 - (int)(u * 30) - i * 6, 3, PINK);
      }
      break;
    case A_CLEAN:
      for (int i = 0; i < 9; i++) {                                     // bubbles rising
        int y = 116 - (int)(fmodf(t * 1.4f + i * 0.11f, 1.0f) * 120), x = 12 + i * 11 + ((i & 1) ? 3 : -3), r = 3 + (i % 3) * 2;
        s.drawCircle(x, y, r, RGB(205, 238, 255)); s.drawPixel(x - r / 2, y - r / 2, WHITE);
      }
      for (int i = 0; i < 3; i++) star(s, i == 0 ? 20 : (i == 1 ? 92 : 84), i == 0 ? 30 : (i == 1 ? 36 : 88), 3 + (int)((now / 90 + i) % 4), WHITE);
      break;
    case A_HEAL: {
      int pr = 13 + (int)((now / 120) % 3);
      s.fillCircle(88, 22, pr, RGB(120, 220, 150)); s.fillRect(88 - 2, 22 - pr / 2, 5, pr + 1, WHITE); s.fillRect(88 - pr / 2, 22 - 2, pr + 1, 5, WHITE);
      for (int i = 0; i < 3; i++) heart(s, 24 + i * 30, 112 - (int)(fmodf(t * 1.2f + i * 0.3f, 1.0f) * 80), 3, PINK);
      if (t > 0.5f) for (int i = 0; i < 4; i++) star(s, 20 + i * 24, 20 + ((i & 1) ? 18 : 0), 3 + (int)((now / 100 + i) % 3), RGB(190, 255, 200));
      break; }
    case A_WAKE:
      s.fillRect(84, 6, 5, 14, PINK); s.fillRect(84, 24, 5, 5, PINK);   // a surprised "!"
      break;
    case A_SCOLD: {
      uint16_t red = RGB(235, 60, 60);
      int pulse = (now / 110) & 1;                                       // an angry mark that throbs
      for (int k = 0; k < 4; k++) {
        int dx = (k & 1) ? 7 + pulse : -7 - pulse, dy = (k & 2) ? 7 + pulse : -7 - pulse;
        s.drawLine(90, 20, 90 + dx, 20 + dy, red); s.drawLine(91, 20, 91 + dx, 20 + dy, red);
        s.drawLine(90 + dx / 2, 20, 90 + dx / 2, 20 + dy, red);
      }
      for (int sgn = -1; sgn <= 1; sgn += 2) {                           // stern eyebrows, slanting inwards
        int ex = 55 + sgn * 15;
        s.drawLine(ex - sgn * 9, 40, ex + sgn * 7, 47, INK); s.drawLine(ex - sgn * 9, 41, ex + sgn * 7, 48, INK);
      }
      if (t > 0.5f) {                                                    // then a tear rolls down
        float u = (t - 0.5f) / 0.5f; int ty = 56 + (int)(u * 30);
        s.fillCircle(40, ty, 2, RGB(120, 190, 255)); s.fillTriangle(38, ty, 42, ty, 40, ty - 5, RGB(120, 190, 255));
      }
      break; }
    default: break;
  }
}

static void drawDetailFace(int frame) {
  Pet p; xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[sel]; xSemaphoreGive(lockPets);
  uint32_t now = millis();
  bool anim = animRunning();
  float t = anim ? (float)(now - animStart) / ANIM_MS : 0;
  if (anim) { animPet(p, t, now); frame = (now / 150) & 3; }
  faceSpr.fillSprite(moodBg(moodOf(p)));
  if (anim) animBack(faceSpr, t, now);
  int shake = (anim && animKind == A_SCOLD && t < 0.5f) ? (((now / 60) & 1) ? 4 : -4) : 0;
  drawPet(faceSpr, 55 + shake, 56, 38, p, sel, frame);
  if (anim) animFront(faceSpr, t, now);
  faceSpr.pushSprite(10, 54);
}

static bool queueCare(const char* a1, const char* a2) {
  Pet p; xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[sel]; xSemaphoreGive(lockPets);
  if (!p.have || p.dead || p.id[0] == 0) { setToast("nobody to care for"); return false; }
  bool busy = false;
  xSemaphoreTake(lockPets, portMAX_DELAY);
  if (act.busy) busy = true;
  else {
    act.busy = true; act.pending = true; act.slot = sel;
    strlcpy(act.petId, p.id, sizeof act.petId); strlcpy(act.action, a1, sizeof act.action); strlcpy(act.action2, a2, sizeof act.action2);
  }
  xSemaphoreGive(lockPets);
  setToast(busy ? "still sending..." : "sending...");
  return !busy;
}

// --- play: catch the sparkles ----------------------------------------------------------------------------------------
// Twelve sparkles pop up one after another and shrink away. Catch at least 4 and a real "play" is sent to the pet;
// catch 9 or more and a "praise" goes with it.
struct Game {
  int round = 0, score = 0, sx = 0, sy = 0, life = 1200;
  bool active = false, over = false;
  uint32_t spawnAt = 0, expireAt = 0, eraseAt = 0, hopUntil = 0, overAt = 0;
  Pet pet;
};
static Game g;
static const int ROUNDS = 12, NEED_PLAY = 4, NEED_PRAISE = 9;

static void gameHeader() {
  tft.fillRect(0, 0, 320, 26, BG);
  char t[40]; snprintf(t, sizeof t, "Catch the sparkles!  %d caught", g.score);
  tft.setTextColor(RGB(255, 225, 235), BG); tft.setTextDatum(TL_DATUM); tft.drawString(t, 8, 4, 2);
  tft.setTextDatum(TR_DATUM); tft.drawString("x", 312, 4, 2);
  tft.fillRect(0, 22, 320 * g.round / ROUNDS, 3, PINK);
}
static void sparkle(int x, int y, int r, uint16_t c) {
  int w = max(2, r / 4);
  tft.fillTriangle(x, y - r, x - w, y, x + w, y, c); tft.fillTriangle(x, y + r, x - w, y, x + w, y, c);
  tft.fillTriangle(x - r, y, x, y - w, x, y + w, c); tft.fillTriangle(x + r, y, x, y - w, x, y + w, c);
  tft.fillCircle(x, y, max(2, r / 5), WHITE);
}
static void gameErase() { tft.fillRect(g.sx - 28, g.sy - 28, 57, 57, BG); }

static void gameStart() {
  g = Game();
  xSemaphoreTake(lockPets, portMAX_DELAY); g.pet = pets[sel]; xSemaphoreGive(lockPets);
  g.pet.asleep = false; g.pet.hunger = max(g.pet.hunger, 2); if (!g.pet.sick) g.pet.happiness = max(g.pet.happiness, 3);
  g.spawnAt = millis() + 700;
  mode = GAME; needFull = true;
}
static void gameFinish() {
  g.over = true; g.overAt = millis() + 2800; g.active = false;
  bool play = g.score >= NEED_PLAY, praise = g.score >= NEED_PRAISE;
  tft.fillRect(124, 28, 196, 206, BG);
  tft.setTextColor(praise ? PINK : (play ? RGB(150, 235, 180) : RGB(255, 220, 120)), BG); tft.setTextDatum(MC_DATUM);
  tft.drawString(praise ? "Amazing!" : (play ? "Nice!" : "Oh no..."), 222, 90, 4);
  char t[48]; snprintf(t, sizeof t, "%d of %d caught", g.score, ROUNDS);
  tft.setTextColor(RGB(255, 225, 235), BG); tft.drawString(t, 222, 126, 2);
  tft.drawString(praise ? "play + praise sent" : (play ? "play sent" : "catch 4 to send play"), 222, 150, 2);
  if (play) queueCare("play", praise ? "praise" : "");
}
static void gameStep(int frame, bool fc) {
  uint32_t now = millis();
  if (needFull) { needFull = false; tft.fillScreen(BG); gameHeader(); fc = true; }
  if (g.over) { if ((int32_t)(now - g.overAt) > 0) { mode = DETAIL; needFull = true; } return; }
  if (g.eraseAt && (int32_t)(now - g.eraseAt) > 0) { gameErase(); g.eraseAt = 0; }
  if (!g.active && (int32_t)(now - g.spawnAt) >= 0) {
    if (g.round >= ROUNDS) { gameFinish(); return; }
    if (g.eraseAt) { gameErase(); g.eraseAt = 0; }
    g.sx = 156 + esp_random() % 136; g.sy = 56 + esp_random() % 136;
    g.life = max(650, 1350 - g.round * 55); g.expireAt = now + g.life; g.active = true;
  }
  static uint32_t lastTick = 0; uint32_t tick = now / 90;
  bool hop = (int32_t)(g.hopUntil - now) > 0;
  if (g.active) {
    if ((int32_t)(now - g.expireAt) >= 0) { gameErase(); g.active = false; g.round++; g.spawnAt = now + 250; gameHeader(); }
    else if (tick != lastTick) {
      gameErase();
      float k = (float)(g.expireAt - now) / g.life;
      sparkle(g.sx, g.sy, 9 + (int)(11 * k) + ((tick & 1) ? 2 : 0), (k < 0.3f) ? RGB(255, 170, 120) : RGB(255, 235, 120));
    }
  }
  if (tick != lastTick || fc) {
    faceSpr.fillSprite(BG);
    drawPet(faceSpr, 55, hop ? 62 : 72, 34, g.pet, sel, hop ? 1 : frame);
    faceSpr.pushSprite(8, 60);
  }
  lastTick = tick;
}
static void gameTap(int x, int y) {
  if (y < 26 && x > 280) { mode = DETAIL; needFull = true; return; }   // the little x quits without sending anything
  if (!g.active || g.over) return;
  int dx = x - g.sx, dy = y - g.sy;
  if (dx * dx + dy * dy > 30 * 30) return;
  g.score++; g.round++; g.active = false; g.spawnAt = millis() + 200; g.hopUntil = millis() + 380;
  gameErase();
  for (int k = 0; k < 4; k++) heartOnScreen(g.sx + (k - 2) * 12 + 6, g.sy - 6 - (k & 1) * 8);
  g.eraseAt = millis() + 320;
  gameHeader();
}

static void careTapped(int i) {
  Pet p; xSemaphoreTake(lockPets, portMAX_DELAY); p = pets[sel]; xSemaphoreGive(lockPets);
  if (!p.have || p.dead || p.id[0] == 0) { setToast("nobody to care for"); return; }
  if (p.asleep && i != 4) { setToast("asleep - tap wake first"); return; }
  if (i == 1) { gameStart(); return; }               // play is a game: the result decides what gets sent
  if (queueCare(CARE[i].action, "")) startAnim(i == 0 ? A_FEED : (i == 2 ? A_CLEAN : (i == 3 ? A_HEAL : (i == 4 ? A_WAKE : A_SCOLD))));
}

static bool touchDown = false;
static void handleTouch() {
  TouchPoint t = touch.getTouch();
  bool down = t.zRaw > 200;
  if (down && !touchDown) {                          // act on the press, once
    int x = t.x, y = t.y;
    if (mode == GAME) {
      gameTap(x, y);
    } else if (mode == GRID) {
      if (y >= HEADER_H) {
        int col = constrain(x / TILE_W, 0, 3), r = constrain((y - HEADER_H) / TILE_H, 0, 3);
        sel = r * 4 + col; mode = DETAIL; needFull = true;
      }
    } else if (y >= 210) {
      if (x < 105) { sel = (sel + PETS - 1) % PETS; needFull = true; }
      else if (x > 212) { sel = (sel + 1) % PETS; needFull = true; }
      else { mode = GRID; needFull = true; }
    } else if (y >= CARE_Y - 4 && y < 210) {
      careTapped(constrain((x - 3) / 53, 0, CARE_N - 1));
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
  tft.fillScreen(BG);
  pinMode(21, OUTPUT); digitalWrite(21, HIGH);       // backlight
  touch.begin();
  tileSpr.setColorDepth(16); tileSpr.createSprite(TILE_W - 4, TILE_H - 4);
  faceSpr.setColorDepth(16); faceSpr.createSprite(110, 118);
  xTaskCreatePinnedToCore(netTask, "net", 20000, nullptr, 1, nullptr, 0);
}

void loop() {
  handleTouch();
  int frame = (millis() / 380) % 4;
  static int lastFrame = -1;
  bool fc = frame != lastFrame; lastFrame = frame;
  if (mode == GAME) {
    gameStep(frame, fc);
  } else if (mode == GRID) {
    drawGrid(frame, fc);
  } else {
    uint32_t v; xSemaphoreTake(lockPets, portMAX_DELAY); v = pets[sel].ver; xSemaphoreGive(lockPets);
    static bool toastWasOn = false;
    uint32_t tv; bool on; xSemaphoreTake(lockPets, portMAX_DELAY); tv = toastVer; on = (int32_t)(toastUntil - millis()) > 0; xSemaphoreGive(lockPets);
    bool toastChanged = tv != drawnToastVer || (toastWasOn && !on);
    toastWasOn = on;
    if (needFull || toastChanged || v != drawnVer[sel]) { needFull = false; drawDetailStatic(); fc = true; }
    static uint32_t lastAnimTick = 0; uint32_t at = millis() / 70;
    if (animKind != A_NONE && !animRunning()) { animKind = A_NONE; fc = true; }   // one clean frame when it ends
    if (fc || (animRunning() && at != lastAnimTick)) { drawDetailFace(frame); lastAnimTick = at; }
    static uint32_t lastAgo = 0;
    if (millis() - lastAgo > 10000) { lastAgo = millis(); Pet q; xSemaphoreTake(lockPets, portMAX_DELAY); q = pets[sel]; xSemaphoreGive(lockPets); drawUpdatedLine(q, moodBg(moodOf(q))); }
  }
  delay(20);
}
