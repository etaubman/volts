# Q03-12 matched browser evidence

Use a dedicated graphical host with ten visible Chromium windows, an unlocked
desktop, Python 3.12, websockets 16.0, Playwright 1.58.0, its Chromium install
and Pillow 11.1.0. From the candidate checkout run

```bash
cargo build --locked --release -p volts-broker --bin volts-broker && python3 -B scripts/desk_browser.py target/release/volts-broker ../desk-images
```

Use a fresh output directory for every run. The driver seeds 40 books of
125 symbols and opens ten independent browser tabs and ten Python sockets.
Each pair observes the same sorted 120-row cut. To make timestamps comparable,
all readers share the same host and follow the same visible symbol in book
zero. The driver sends 120 identified updates at scheduled 250 ms intervals.

Read `report.json` by pair and update ID. Times are Unix milliseconds.
Python records receive and model application. Chromium records receive,
application at the complete cut, animation callback and page visibility.
The first captured compositor image carrying the update's binary marker
supplies the displayed timestamp from the DevTools screencast metadata.
Inspect the corresponding PNG in the zero-based pair directory. This measures
the compositor and includes capture overhead. It cannot measure physical
monitor scanout.

A missing image, hidden tab, inconsistent time order or missing update
fails the point. Review every recorded callback gap above 25 ms alongside
missing frame IDs. Gaps alone are not proof of compositor drops. The check
measures timing and does not establish relative speed. For comparisons keep
A/A then alternating A/B evidence under identical capture and CPU settings.

`python3 -B scripts/test_desk_browser.py` exercises reporting controls.
Appending `--smoke` to the driver runs one headless pair with four updates.
Only this reduced setup has been exercised locally. The release measurement
remains blocked on the ten-window host.
