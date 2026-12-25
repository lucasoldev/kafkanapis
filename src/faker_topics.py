"""Faker event packages shared by the setup command and both clients."""

import json
from pathlib import Path

PACKAGES = json.loads(
    (Path(__file__).resolve().parents[1] / "faker_packages.json").read_text(
        encoding="utf-8"
    )
)
TOPICS = [package["topic"] for package in PACKAGES.values()]
for name, package in PACKAGES.items():
    if not name.islower() or package["topic"] != f"fake-data.{name}":
        raise ValueError(f"Invalid Faker topic for {name}: {package['topic']}")
