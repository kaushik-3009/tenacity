#!/bin/sh
# Wraps src/page.html (a page body fragment, also published as a claude.ai artifact)
# into public/index.html, the folder Vercel serves.
set -e
cd "$(dirname "$0")"
{
  printf '<!doctype html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">\n'
  sed -n '1,/^<style>/{/^<style>/!p}' src/page.html
  printf '<style>html{color-scheme:light}body{margin:0}[hidden]{display:none!important}img{max-width:100%%}</style>\n</head>\n<body>\n'
  sed -n '/^<style>/,$p' src/page.html
  printf '</body>\n</html>\n'
} > public/index.html
echo "wrote public/index.html"
