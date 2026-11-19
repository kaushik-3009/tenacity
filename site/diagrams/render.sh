#!/bin/sh
# Renders diagrams.html to PNGs (light and dark, 2x) with headless Edge or Chrome.
# Usage: sh render.sh [output-dir]   (default: the engine README images, docs/img)
set -e
cd "$(dirname "$0")"
OUT=${1:-../../docs/img}; mkdir -p "$OUT"
B=${BROWSER:-"/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"}
URL="file:///$(cygpath -m "$PWD" 2>/dev/null || pwd)/diagrams.html"
for fig in arch:1280,760 crash:1280,600; do
  name=${fig%%:*}; size=${fig#*:}
  for scheme in light:1 dark:0; do
    "$B" --headless=new --disable-gpu --hide-scrollbars --force-device-scale-factor=2 \
      --window-size=$size --virtual-time-budget=4000 --blink-settings=preferredColorScheme=${scheme#*:} \
      --screenshot="$(cygpath -w "$OUT" 2>/dev/null || echo "$OUT")/$name-${scheme%%:*}.png" "$URL#$name" 2>&1 | grep written
  done
done
