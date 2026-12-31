<p align="center"><img src="crates/shipvoyage/assets/logo.png" width="560" alt="NeuGI ShipVoyage"></p>

<p align="center"><b>3.1 MB peak memory. Kill -9 resume, rollback in 0.043 ms.</b></p>

<p align="center">Part of the NeuGI ship ecosystem. <a href="https://neugi.com">neugi.com</a></p>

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

Part of the NeuGI ship ecosystem: private, local-first Indonesian AI
that runs on the hardware people already own. Data stays in the
building.

Built by NeuGI, Jakarta, since July 2025. Founder/CEO: Rangga Prayoga
Hermawan, rangga@neugi.com. More at [neugi.com](https://neugi.com).
Identity: navy `#070d1f`, orange `#ff7a1a`, bone `#f5f0e6`.
