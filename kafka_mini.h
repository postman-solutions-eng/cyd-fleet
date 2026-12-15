// kafka_mini.h - a tiny Kafka consumer for the ESP32.
//
// It does exactly what the fleet display needs and nothing more:
//   1. SASL PLAIN login (SaslHandshake v1 + SaslAuthenticate v0) over an already-open TLS connection
//   2. ListOffsets v1 to find the end of each partition
//   3. Fetch v4 starting at (end - 1), which on the compacted status topic is the newest card per pet
// One partition is one pet, so one Fetch answers for the whole fleet.
#pragma once
#include <Arduino.h>
#include <Client.h>

class KafkaMini {
 public:
  // Called once per partition with its newest record. value == nullptr means a tombstone (the pet died).
  typedef void (*RecordCb)(int partition, int64_t offset, const uint8_t* value, int32_t valueLen, void* ctx);

  explicit KafkaMini(Client& c) : c_(c) {}

  const char* error() const { return err_; }

  bool saslPlain(const char* user, const char* pass) {
    W w; w.str("PLAIN");
    if (!roundTrip(17, 1, w)) return false;
    R r(resp_, respLen_);
    if (r.i16() != 0) return fail("sasl handshake refused");
    free(resp_); resp_ = nullptr;

    size_t ul = strlen(user), pl = strlen(pass);
    W a; a.i32((int32_t)(ul + pl + 2)); a.i8(0); a.raw(user, ul); a.i8(0); a.raw(pass, pl);
    if (!roundTrip(36, 0, a)) return false;
    R r2(resp_, respLen_);
    int16_t e = r2.i16();
    free(resp_); resp_ = nullptr;
    if (e != 0) return fail("login refused");
    return true;
  }

  bool latestPerPartition(const char* topic, int partitions, RecordCb cb, void* ctx) {
    int64_t latest[32];
    if (partitions > 32) return fail("too many partitions");

    // ListOffsets v1: replica -1, one topic, N partitions, timestamp -1 = latest
    W w; w.i32(-1); w.i32(1); w.str(topic); w.i32(partitions);
    for (int p = 0; p < partitions; p++) { w.i32(p); w.i64(-1); }
    if (!roundTrip(2, 1, w)) return false;
    {
      R r(resp_, respLen_);
      r.i32();                       // topics
      r.skip(r.i16());               // topic name
      int32_t n = r.i32();
      for (int i = 0; i < n && r.ok; i++) {
        int32_t part = r.i32(); int16_t e = r.i16(); r.i64(); int64_t off = r.i64();
        if (part >= 0 && part < partitions) latest[part] = (e == 0) ? off : 0;
      }
      bool ok = r.ok;
      free(resp_); resp_ = nullptr;
      if (!ok) return fail("bad offsets reply");
    }

    // Fetch v4: only partitions that have data, starting at the last record
    int want = 0;
    for (int p = 0; p < partitions; p++) if (latest[p] > 0) want++;
    if (want == 0) return true;
    W f; f.i32(-1); f.i32(1500); f.i32(1); f.i32(1 << 20); f.i8(0);
    f.i32(1); f.str(topic); f.i32(want);
    for (int p = 0; p < partitions; p++) if (latest[p] > 0) { f.i32(p); f.i64(latest[p] - 1); f.i32(4096); }
    if (!roundTrip(1, 4, f)) return false;

    R r(resp_, respLen_);
    r.i32();                         // throttle
    r.i32();                         // topics
    r.skip(r.i16());                 // topic name
    int32_t pc = r.i32();
    for (int i = 0; i < pc && r.ok; i++) {
      int32_t part = r.i32(); int16_t e = r.i16(); r.i64(); r.i64();
      int32_t aborted = r.i32(); if (aborted > 0) r.skip(aborted * 16);
      int32_t rl = r.i32();
      if (!r.ok || rl < 0 || (size_t)rl > r.left()) { r.ok = false; break; }
      const uint8_t* rec = resp_ + r.pos; r.skip(rl);
      if (e == 0 && rl > 0) lastRecord(rec, rl, part, cb, ctx);
    }
    bool ok = r.ok;
    free(resp_); resp_ = nullptr;
    return ok ? true : fail("bad fetch reply");
  }

  // Sends one record to one partition (Produce v3, acks=1) and waits for the broker's answer.
  bool produce(const char* topic, int partition, const char* key, const char* value, int64_t tsMs) {
    size_t kl = strlen(key), vl = strlen(value);
    W rec; rec.i8(0); rec.varint(0); rec.varint(0); rec.varint((int64_t)kl); rec.raw(key, kl);
    rec.varint((int64_t)vl); rec.raw(value, vl); rec.varint(0);
    W body;                                                  // everything the CRC covers
    body.i16(0); body.i32(0); body.i64(tsMs); body.i64(tsMs); body.i64(-1); body.i16(-1); body.i32(-1); body.i32(1);
    body.varint((int64_t)rec.n); body.bytes(rec.b, rec.n);
    if (body.n >= sizeof body.b - 1 || rec.n >= sizeof rec.b - 1) return fail("message too big");
    uint32_t crc = crc32c(body.b, body.n);
    W batch; batch.i64(0); batch.i32((int32_t)(4 + 1 + 4 + body.n)); batch.i32(-1); batch.i8(2); batch.i32((int32_t)crc);
    batch.bytes(body.b, body.n);
    W req; req.i16(-1); req.i16(1); req.i32(5000); req.i32(1); req.str(topic); req.i32(1);
    req.i32(partition); req.i32((int32_t)batch.n); req.bytes(batch.b, batch.n);
    if (!roundTrip(0, 3, req)) return false;
    R r(resp_, respLen_);
    r.i32(); r.skip(r.i16()); r.i32(); r.i32();              // topics, topic name, partitions, partition
    int16_t e = r.i16();
    bool ok = r.ok;
    free(resp_); resp_ = nullptr;
    if (!ok) return fail("bad produce reply");
    if (e != 0) { snprintf(errbuf_, sizeof errbuf_, "refused (code %d)", e); err_ = errbuf_; return false; }
    return true;
  }

 private:
  // --- bounds-checked big-endian reader --------------------------------------------------------
  struct R {
    const uint8_t* b; size_t n; size_t pos = 0; bool ok = true;
    R(const uint8_t* b_, size_t n_) : b(b_), n(n_) {}
    size_t left() const { return n - pos; }
    bool need(size_t k) { if (!ok || left() < k) { ok = false; return false; } return true; }
    void skip(size_t k) { if (need(k)) pos += k; }
    int8_t i8() { if (!need(1)) return 0; return (int8_t)b[pos++]; }
    int16_t i16() { if (!need(2)) return 0; int16_t v = (b[pos] << 8) | b[pos + 1]; pos += 2; return v; }
    int32_t i32() { if (!need(4)) return 0; int32_t v = ((uint32_t)b[pos] << 24) | (b[pos+1] << 16) | (b[pos+2] << 8) | b[pos+3]; pos += 4; return v; }
    int64_t i64() { uint32_t hi = (uint32_t)i32(); uint32_t lo = (uint32_t)i32(); return ((int64_t)hi << 32) | lo; }
    int64_t zigzag() {              // varint / varlong as used inside record batches
      uint64_t v = 0; int shift = 0;
      for (;;) {
        if (!need(1) || shift > 63) { ok = false; return 0; }
        uint8_t x = b[pos++]; v |= (uint64_t)(x & 0x7F) << shift;
        if (!(x & 0x80)) break; shift += 7;
      }
      return (int64_t)(v >> 1) ^ -(int64_t)(v & 1);
    }
  };

  // --- request writer -----------------------------------------------------------------------------
  struct W {
    uint8_t b[1400]; size_t n = 0;
    void i8(int v) { if (n < sizeof b) b[n++] = (uint8_t)v; }
    void i16(int v) { i8(v >> 8); i8(v); }
    void i32(int32_t v) { i16(v >> 16); i16(v); }
    void i64(int64_t v) { i32((int32_t)(v >> 32)); i32((int32_t)v); }
    void raw(const char* s, size_t k) { for (size_t i = 0; i < k; i++) i8(s[i]); }
    void str(const char* s) { size_t k = strlen(s); i16((int)k); raw(s, k); }
    void bytes(const uint8_t* s, size_t k) { for (size_t i = 0; i < k; i++) i8(s[i]); }
    void varint(int64_t v) {                  // zigzag, as used inside record batches
      uint64_t z = ((uint64_t)v << 1) ^ (uint64_t)(v >> 63);
      while (z >= 0x80) { i8((int)((z & 0x7F) | 0x80)); z >>= 7; }
      i8((int)z);
    }
  };

  static uint32_t crc32c(const uint8_t* d, size_t n) {   // Castagnoli, as Kafka record batches require
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < n; i++) { c ^= d[i]; for (int b = 0; b < 8; b++) c = (c >> 1) ^ (0x82F63B78u & (0u - (c & 1u))); }
    return ~c;
  }

  bool fail(const char* m) { err_ = m; return false; }

  bool readFully(uint8_t* dst, size_t n) {
    size_t got = 0; uint32_t deadline = millis() + 12000;
    while (got < n) {
      int a = c_.available();
      if (a > 0) { int k = c_.read(dst + got, min((size_t)a, n - got)); if (k > 0) got += k; }
      else if (!c_.connected() || (int32_t)(millis() - deadline) > 0) return false;
      else delay(2);
    }
    return true;
  }

  // Sends one request and leaves the reply body (after the correlation id) in resp_/respLen_.
  bool roundTrip(int16_t api, int16_t ver, const W& body) {
    static const char CLIENT[] = "cyd-fleet";
    uint8_t head[4 + 2 + 2 + 4 + 2 + sizeof CLIENT];
    size_t hl = 0;
    int32_t total = 2 + 2 + 4 + 2 + (int32_t)(sizeof CLIENT - 1) + (int32_t)body.n;
    auto p32 = [&](int32_t v) { head[hl++] = v >> 24; head[hl++] = v >> 16; head[hl++] = v >> 8; head[hl++] = v; };
    auto p16 = [&](int v) { head[hl++] = v >> 8; head[hl++] = v; };
    p32(total); p16(api); p16(ver); p32(++corr_); p16(sizeof CLIENT - 1);
    for (size_t i = 0; i < sizeof CLIENT - 1; i++) head[hl++] = CLIENT[i];
    if (c_.write(head, hl) != hl || c_.write(body.b, body.n) != body.n) return fail("send failed");

    uint8_t szb[4];
    if (!readFully(szb, 4)) return fail("no reply");
    int32_t sz = ((int32_t)szb[0] << 24) | (szb[1] << 16) | (szb[2] << 8) | szb[3];
    if (sz < 4 || sz > 60000) return fail("reply size");
    uint8_t* buf = (uint8_t*)malloc(sz);
    if (!buf) return fail("out of memory");
    if (!readFully(buf, sz)) { free(buf); return fail("short reply"); }
    int32_t corr = ((int32_t)buf[0] << 24) | (buf[1] << 16) | (buf[2] << 8) | buf[3];
    if (corr != corr_) { free(buf); return fail("wrong reply"); }
    // keep the allocation, expose the body past the correlation id
    resp_ = buf;
    memmove(buf, buf + 4, sz - 4); respLen_ = sz - 4;
    return true;
  }

  // Walks every batch in a partition's fetch data and reports the last record.
  void lastRecord(const uint8_t* d, size_t len, int part, RecordCb cb, void* ctx) {
    size_t p = 0; bool have = false; int64_t lastOff = 0; const uint8_t* lastVal = nullptr; int32_t lastLen = -1;
    while (p + 61 <= len) {
      R h(d + p, len - p);
      int64_t base = h.i64(); int32_t blen = h.i32();
      if (blen < 49 || (size_t)blen + 12 > len - p) break;           // partial batch at the end
      h.skip(5);                                                       // leader epoch + magic
      h.skip(4);                                                       // crc
      int16_t attrs = h.i16(); h.skip(4 + 8 + 8 + 8 + 2 + 4);
      int32_t n = h.i32();
      if (attrs & 7) { err_ = "compressed batch"; p += 12 + blen; continue; }
      for (int i = 0; i < n && h.ok; i++) {
        int64_t rl = h.zigzag(); size_t start = h.pos;
        h.skip(1); h.zigzag();                                          // attributes, timestamp delta
        int64_t od = h.zigzag();
        int64_t kl = h.zigzag(); if (kl > 0) h.skip(kl);
        int64_t vl = h.zigzag();
        const uint8_t* v = nullptr;
        if (vl >= 0 && h.need(vl)) { v = d + p + h.pos; h.skip(vl); }
        if (!h.ok) break;
        have = true; lastOff = base + od; lastVal = v; lastLen = (int32_t)vl;
        h.pos = start + rl;                                             // jump past headers
      }
      p += 12 + blen;
    }
    if (have) cb(part, lastOff, lastVal, lastLen, ctx);
  }

 public:
  ~KafkaMini() { if (resp_) free(resp_); }

 private:
  Client& c_;
  uint8_t* resp_ = nullptr;
  size_t respLen_ = 0;
  int32_t corr_ = 0;
  const char* err_ = "";
  char errbuf_[32];
};
