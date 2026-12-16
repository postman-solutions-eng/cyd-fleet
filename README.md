# cyd-fleet

The sixteen Tamagotchis of the [Carebert](https://github.com/postman-solutions-eng/astropet-care) demo on a
**Cheap Yellow Display** (ESP32-2432S028, 2.8" touch screen). The board reads the Kafka topic
`demo.egbert.status` directly.

<img width="2556" height="1179" alt="kafka-tamagotchis" src="https://github.com/user-attachments/assets/d35f2541-8e38-424c-90d4-ea96830e583a" />

- **Grid:** one tile per pet (slot 0 to 15), coloured by state (fine, asleep, hungry or sad, sick, dead), with a
  hunger and a happiness bar.
- **Look:** every pet is a pastel blob with its own colour and ears and a face that follows its mood. Pets blink and bob,
  sleepers get drifting "z"s, sick ones turn green, dead ones become ghosts. Happiness is four hearts, hunger four cookies.
- **Details:** touch a tile to see that pet's full status card. `<` and `>` move to the neighbouring pet, `back` returns to the grid.
- **Care:** the detail view has **feed**, **clean**, **heal** (medicine), **wake** (`lights_on`, the emergency wake-up) and **scold**.
  Each action has a little animation. A scold only earns discipline when the pet cries for attention without a real need;
  otherwise it costs the pet a heart, so use it with care.
  Each tap sends the same care message Carebert sends: the key is the pet id, the partition is its slot, the author is `CYD`.
  A sleeping pet refuses everything except the lights, so only **wake** is active for it.
- **Play:** a mini-game. Twelve sparkles pop up and shrink away; catch 4 or more and a `play` is sent, catch 9 or more and a
  `praise` goes with it. Fewer than 4 sends nothing. The little `x` at the top right quits.
- **Refresh:** every 15 seconds, and 2.5 seconds after a care message so you see its effect.

<img width="2556" height="1179" alt="kafka-egbert" src="https://github.com/user-attachments/assets/f1ed17e3-ab91-4925-a8cd-030fe9b36a24" />

## How it works

`demo.egbert.status` is compacted and has one partition per pet, so the newest record of each partition is that pet's
current card. [`kafka_mini.h`](kafka_mini.h) is a minimal Kafka client (SASL PLAIN, ListOffsets, Fetch, Produce) that asks for
the last record of all 16 partitions in one request and sends the care messages. The connection is TLS, pinned to the broker's self-signed
certificate in [`broker_cert.h`](broker_cert.h). The network runs in its own task, so the touch screen stays responsive.

## Postman collections

The same topics are also covered by Postman Kafka collections, so you can read the pets' status, play Carebert or play a pet
without any hardware:

- **Documentation site:** [Kafka Tamagotchi](https://kafka-tamagotchi.docs.buildwithfern.com) describes the pets, the four topics (with their AsyncAPI documents)
  and the collections
- **Public workspace:** [Kafka Tamagotchi Example](https://go.postman.co/workspace/Kafka-Tamagotchi-Example~5c80659c-a605-4286-ab45-d9863345736b/overview)
  (collections, AsyncAPI specs and environments you can run; the read-only login is already filled in)
- **In this repo:** [`postman/`](postman) holds copies of the two collections
  ([`Egbert and Carebert over Kafka`](postman/collections/Egbert%20and%20Carebert%20over%20Kafka) and the
  [schema-linked variant](postman/collections/Egbert%20and%20Carebert%20over%20Kafka%20-%20Schema%20Linked)), the three
  [environments](postman/environments) and the four [AsyncAPI specs](postman/specs). [`postman/README.md`](postman/README.md)
  shows how to run them with the Postman CLI. They come from the
  [Carebert repo](https://github.com/postman-solutions-eng/astropet-care).

## Documentation site

The site [kafka-tamagotchi.docs.buildwithfern.com](https://kafka-tamagotchi.docs.buildwithfern.com) is built with [Fern](https://buildwithfern.com). Its source is in
[`fern/`](fern): `docs.yml` holds the navigation and theme, and `pages/` holds the pages (an overview, the pets, one page per
topic and the Postman collections).

To publish a change, you need to belong to the Fern organization named in [`fern/fern.config.json`](fern/fern.config.json)
and an API key for it in `FERN_TOKEN`. Run these from the repository root:

```
fern check
FERN_TOKEN=... fern generate --docs --preview        # a temporary preview address
FERN_TOKEN=... fern generate --docs --no-prompt      # the live site
```

## Build and flash

You need a WiFi network with internet access (2.4 GHz; a phone hotspot works), a USB cable, and `arduino-cli` with the
ESP32 core and the `TFT_eSPI` and `XPT2046_Bitbang_Slim` libraries:

```
brew install arduino-cli
arduino-cli core install esp32:esp32
arduino-cli lib install TFT_eSPI XPT2046_Bitbang_Slim
```

Copy `secrets.h.example` to `secrets.h` and fill in your WiFi, the read-only demo login for the display, and a login that
may write to `demo.carebert.care` for the care buttons (`secrets.h` is gitignored).
Then:

```
./build.sh ili upload /dev/cu.usbserial-XXXX
```

Use `st7789` instead of `ili` for the board variant that has a USB-C port next to the micro-USB one (different display
chip, inverted colours). The demo broker is best effort and may be reset or removed.

Board details: [ESP32-Cheap-Yellow-Display](https://github.com/witnessmenow/ESP32-Cheap-Yellow-Display).
