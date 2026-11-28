"""Places and distances for the demo map.

Coordinates are approximate town-centre positions, used only to draw the map and to
simulate movement. Road distance is estimated as straight-line distance x ROAD_FACTOR,
which is a rough assumption, not a measured road distance.
"""
from math import asin, cos, radians, sin, sqrt

ROAD_FACTOR = 1.25

TOWNS = {
    "Gaborone": (-24.654, 25.908),
    "Lobatse": (-25.224, 25.676),
    "Kanye": (-24.982, 25.346),
    "Molepolole": (-24.406, 25.495),
    "Mahalapye": (-23.104, 26.814),
    "Palapye": (-22.546, 27.125),
    "Serowe": (-22.387, 26.710),
    "Francistown": (-21.170, 27.508),
    "Selebi-Phikwe": (-21.979, 27.840),
    "Nata": (-20.211, 26.181),
    "Kasane": (-17.798, 25.152),
    "Maun": (-19.983, 23.417),
    "Border post": (-24.700, 26.080),
    "Johannesburg": (-26.204, 28.047),
}
BORDERS = {"Border post"}


def km(a: tuple, b: tuple) -> float:
    """Estimated road km between two (lat, lon) points."""
    lat1, lon1, lat2, lon2 = map(radians, (a[0], a[1], b[0], b[1]))
    h = sin((lat2 - lat1) / 2) ** 2 + cos(lat1) * cos(lat2) * sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * asin(sqrt(h)) * ROAD_FACTOR


def lerp(a: tuple, b: tuple, f: float) -> tuple:
    return (a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f)
