#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Render SVG kiến trúc → PNG bằng Chrome headless.
#
# Chrome đã có sẵn trên macOS; không cần cài thêm dependency như
# graphviz / cairosvg / rsvg-convert.
#
# Usage:
#   bash scripts/render_diagram_png.sh
#   bash scripts/render_diagram_png.sh --scale 2
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

SVG="image-end-end/gameguard_end_to_end_flow.svg"
PNG="image-end-end/gameguard_end_to_end_flow.png"
SCALE=1
FORCE=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --scale) SCALE="$2"; shift 2 ;;
        --svg) SVG="$2"; shift 2 ;;
        --out) PNG="$2"; shift 2 ;;
        --force) FORCE=1; shift ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

# ── Tìm Chrome/Chromium ───────────────────────────────────────────────────────
CHROME=""
for CAND in \
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
    "/Applications/Chromium.app/Contents/MacOS/Chromium" \
    "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge" \
    "/usr/bin/google-chrome" \
    "/usr/bin/chromium" \
    "/usr/bin/chromium-browser"; do
    if [[ -x "$CAND" ]]; then CHROME="$CAND"; break; fi
done

if [[ -z "$CHROME" ]]; then
    echo "✗ Không tìm thấy Chrome/Chromium để render SVG → PNG."
    echo "  Cài Chrome hoặc dùng công cụ khác, ví dụ:"
    echo "    rsvg-convert -o '$PNG' '$SVG'"
    exit 1
fi

# ── Chống ghi đè sơ đồ chính trong README ─────────────────────────────────────
MAIN_PNG="image-end-end/end-to-end(artrituech).png"
if [[ "$PNG" == "$MAIN_PNG" && "$FORCE" != "1" ]]; then
    echo "✗ '$PNG' là sơ đồ chính đang được nhúng trong README."
    echo "  Nếu thực sự muốn ghi đè, chạy lại với --force."
    echo "  Hoặc dùng --out <đường dẫn khác> để tạo bản riêng."
    exit 1
fi

# ── Đọc kích thước canvas từ SVG ──────────────────────────────────────────────
read -r W H <<<"$(python3 -c "
import re, sys
svg = open('$SVG').read()
m = re.search(r'<svg[^>]*\bwidth=\"(\d+)\"[^>]*\bheight=\"(\d+)\"', svg)
if not m:
    m = re.search(r'viewBox=\"0 0 (\d+) (\d+)\"', svg)
print(m.group(1), m.group(2))
")"

echo "▶ Canvas: ${W}×${H}  (scale ${SCALE}x)"
echo "▶ Browser: $CHROME"

TMP_PNG="$(mktemp -t gg_diagram).png"

"$CHROME" \
    --headless \
    --disable-gpu \
    --no-sandbox \
    --hide-scrollbars \
    --force-device-scale-factor="$SCALE" \
    --screenshot="$TMP_PNG" \
    --window-size="${W},${H}" \
    --default-background-color=0f172aff \
    "file://$(cd "$(dirname "$SVG")" && pwd)/$(basename "$SVG")" 2>/dev/null || true

if [[ ! -s "$TMP_PNG" ]]; then
    echo "✗ Render thất bại (file PNG rỗng)."
    exit 1
fi

cp "$TMP_PNG" "$PNG"
rm -f "$TMP_PNG"

SIZE=$(wc -c < "$PNG" | tr -d ' ')
echo "✓ Đã tạo: $PNG  (${SIZE} bytes, ${W}×${H} @ ${SCALE}x)"
