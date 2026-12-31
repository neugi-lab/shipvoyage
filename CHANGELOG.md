# Changelog

## Unreleased

Logos rebuilt in the MotherShip proper style: the exact 142-dot
dotted spaceship (bone #f3f1ea, orange #f97002, navy #0b0e14) on
every lane, insignia under the keel in the same dot diameter.
Generator: tools/make_logos.py, SVG plus PNG 512 per lane,
contact sheet assets/logo-contact.png.

## 0.1.0, 30 Dec 2026

Rust ecosystem for NeuGI MotherShip, replacing the Python prototypes
as the shipping lane (Rangga direction: Rust for new development,
25 Dec; relay in Rust, 30 Dec). ShipVoyage, WarpBrowser, ShipDock,
PoD, shared shipcore. Measured: 15/15 tests, peak RSS 2.4 to 4.0 MB
per binary, WarpBrowser 4.0 MB against 646 MB controlled Chrome.
