<p align="center"><img src="crates/shipvoyage/assets/logo.png" width="560" alt="NeuGI ShipVoyage"></p>

# NeuGI ShipVoyage

Long coding voyages and one-command site launch for MotherShip.

Part of the [NeuGI MotherShip Rust ecosystem](https://github.com/neugi-lab/ship-ecosystem).
Works alone, integrates totally and optionally:
[contract](https://github.com/neugi-lab/ship-ecosystem/blob/main/docs/MOTHERSHIP.md).

```bash
cargo build --release
./target/release/shipvoyage voyage init/run/resume/context/decide/verify
```

Measured 30 Dec 2026: 3.1 MB peak RSS, 6 x 0.5 s fan-out in 931 to 934 ms total in independent rerun, kill -9 resume done step 1x, rollback swap 0.043 ms. Full record:
[MEASURED.json](MEASURED.json).
