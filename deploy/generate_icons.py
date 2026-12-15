"""Generate site and Telegram icons. Requires Pillow (development only)."""

from pathlib import Path
from xml.etree import ElementTree as ET

from PIL import Image, ImageDraw


ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "web"
GREEN = "#063e32"
YELLOW = "#fae84b"
WHITE = "#ffffff"

# Coordinates are shared by the SVG and raster versions.
SHAPES = (
    ("polygon", ((9, 29), (32, 12), (55, 29)), YELLOW),
    ("rectangle", (14, 32, 50, 36), WHITE),
    ("rectangle", (17, 38, 23, 50), WHITE),
    ("rectangle", (29, 38, 35, 50), WHITE),
    ("rectangle", (41, 38, 47, 50), WHITE),
    ("rectangle", (12, 52, 52, 56), WHITE),
)


def create_svg():
    root = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", viewBox="0 0 64 64")
    ET.SubElement(root, "rect", width="64", height="64", rx="15", fill=GREEN)
    for kind, coordinates, color in SHAPES:
        if kind == "polygon":
            points = " ".join(f"{x},{y}" for x, y in coordinates)
            ET.SubElement(root, kind, points=points, fill=color)
        else:
            left, top, right, bottom = coordinates
            ET.SubElement(root, "rect", x=str(left), y=str(top), width=str(right - left),
                          height=str(bottom - top), fill=color)
    ET.indent(root, space="  ")
    return ET.tostring(root, encoding="unicode") + "\n"


def render(size, rounded):
    scale = 4096 / 64
    image = Image.new("RGBA", (4096, 4096), (0, 0, 0, 0) if rounded else GREEN)
    draw = ImageDraw.Draw(image)
    if rounded:
        draw.rounded_rectangle((0, 0, 4095, 4095), radius=15 * scale, fill=GREEN)
    for kind, coordinates, color in SHAPES:
        if kind == "polygon":
            draw.polygon([(round(x * scale), round(y * scale)) for x, y in coordinates], fill=color)
        else:
            draw.rectangle(tuple(round(value * scale) for value in coordinates), fill=color)
    return image.resize((size, size), Image.Resampling.LANCZOS)


def main():
    (WEB / "favicon.svg").write_text(create_svg(), encoding="utf-8")
    for size in (32, 48, 192, 512):
        render(size, rounded=True).save(WEB / f"icon-{size}.png", optimize=True)
    render(180, rounded=False).save(WEB / "apple-touch-icon.png", optimize=True)
    render(64, rounded=True).save(WEB / "favicon.ico", sizes=[(16, 16), (32, 32), (48, 48), (64, 64)])
    telegram_icon = render(1024, rounded=False).convert("RGB")
    telegram_icon.save(ROOT / "icon.png", optimize=True)
    telegram_icon.save(ROOT / "icon.jpg", quality=95, subsampling=0, optimize=True)


if __name__ == "__main__":
    main()
