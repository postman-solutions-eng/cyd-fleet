#!/usr/bin/env bash
# Build (and optionally flash) the fleet display.  Usage: ./build.sh [ili|st7789] [upload [port]]
# ili     = single micro-USB board (ILI9341).  st7789 = the dual-USB board with the USB-C port (ST7789, inverted colours).
set -euo pipefail
cd "$(dirname "$0")"
variant="${1:-ili}"
COMMON="-DUSER_SETUP_LOADED=1 -DTFT_WIDTH=240 -DTFT_HEIGHT=320 -DTFT_MISO=12 -DTFT_MOSI=13 -DTFT_SCLK=14 -DTFT_CS=15 -DTFT_DC=2 -DTFT_RST=-1 -DTFT_BL=21 -DTFT_BACKLIGHT_ON=HIGH -DUSE_HSPI_PORT -DSPI_FREQUENCY=40000000 -DSPI_READ_FREQUENCY=20000000 -DLOAD_GLCD -DLOAD_FONT2 -DLOAD_FONT4 -DLOAD_GFXFF"
case "$variant" in
  ili)    FLAGS="$COMMON -DILI9341_2_DRIVER" ;;
  st7789) FLAGS="$COMMON -DST7789_DRIVER -DTFT_RGB_ORDER=TFT_BGR -DCYD_INVERT" ;;
  *) echo "variant must be ili or st7789"; exit 2 ;;
esac
FQBN="esp32:esp32:esp32:PartitionScheme=huge_app"
arduino-cli compile --fqbn "$FQBN" --build-property "compiler.cpp.extra_flags=$FLAGS" --output-dir build .
if [ "${2:-}" = "upload" ]; then
  arduino-cli upload --fqbn "$FQBN" -p "${3:-/dev/cu.usbserial-1110}" --input-dir build
fi
