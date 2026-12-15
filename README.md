# cyd-fleet

The sixteen Tamagotchis of the [Carebert](https://github.com/postman-solutions-eng/astropet-care) demo on a
**Cheap Yellow Display** (ESP32-2432S028, 2.8" touch screen). The board reads the Kafka topic
`demo.egbert.status` directly. There is no bridge or server in between.

- **Grid:** one tile per pet (slot 0 to 15), coloured by state (fine, asleep, hungry or sad, sick, dead), with a
  hunger and a happiness bar.
- **Details:** touch a tile to see that pet's full status card. `<` and `>` move to the neighbouring pet, `BACK` returns to the grid.
- **Refresh:** every 15 seconds.

## How it works

`demo.egbert.status` is compacted and has one partition per pet, so the newest record of each partition is that pet's
current card. [`kafka_mini.h`](kafka_mini.h) is a minimal Kafka consumer (SASL PLAIN, ListOffsets, Fetch) that asks for
the last record of all 16 partitions in one request. The connection is TLS, pinned to the broker's self-signed
certificate in [`broker_cert.h`](broker_cert.h). The network runs in its own task, so the touch screen stays responsive.

## Build and flash

You need a WiFi network with internet access (2.4 GHz; a phone hotspot works), a USB cable, and `arduino-cli` with the
ESP32 core and the `TFT_eSPI` and `XPT2046_Bitbang_Slim` libraries:

```
brew install arduino-cli
arduino-cli core install esp32:esp32
arduino-cli lib install TFT_eSPI XPT2046_Bitbang_Slim
```

Copy `secrets.h.example` to `secrets.h` and fill in your WiFi and the read-only demo login (`secrets.h` is gitignored).
Then:

```
./build.sh ili upload /dev/cu.usbserial-XXXX
```

Use `st7789` instead of `ili` for the board variant that has a USB-C port next to the micro-USB one (different display
chip, inverted colours). The demo broker is best effort and may be reset or removed.

Board details: [ESP32-Cheap-Yellow-Display](https://github.com/witnessmenow/ESP32-Cheap-Yellow-Display).
