# Cool Room Monitor — handoff notes

Working notes for the dashboard: where everything lives, how it is deployed, how the
interface is built, and what is still open. Written so a new session can pick the work up
without re-reading the history.

No passwords, usernames, keys or account identifiers belong in this file. The repository
is public.

## Where things live

- **Dashboard** — `http://3.26.219.220:8080`, on an AWS EC2 instance (Ubuntu,
  ap-southeast-2). Files in `/home/ubuntu/coolroom_web`:
  - `coolroom_api.py` — the whole server, Python standard library only, run by the
    systemd service `coolroom`
  - `index.html` — the whole front end in one file
- **Node-RED** — `http://3.26.219.220:1880` (snap). CSV data under
  `/var/snap/node-red/common/`
- **This repository** — `Server/coolroom_api.py` and `Server/index.html` are the two
  deployed files. `main` is what the server pulls.

## Rooms and data sources

| Room | Source | MQTT topic | Stored in |
|---|---|---|---|
| Cool room | main measuring rig | `Sensor_THV_Cool_Room_V2` | `/var/snap/node-red/common/Cool-Room/log` |
| Solar cell | Deye Cloud, pulled by Node-RED | `Solar_Deye_Station_V1` | `coolroom_web/data/solar` |
| Cold room | CORNTROL | `Coldroom_Corntrol_V1` | `coolroom_web/data/corntrol` |
| Combine | the three above together (`coolmix`) | — | — |
| Gas sensor | Mitr Phol rig, separate work | `Gas_Sensor_Main_Mitr_Phol_2` | `/var/snap/node-red/common/Mitr_Phol_Gas_Sensor` |

Solar, cold room and combine are chosen with the source picker inside Cool room. The room
dropdown itself lists only Cool room and Gas sensor.

## What the dashboard does

Pages: Overview, View graph, Power, Control, Calculations, Daily report, Alarms, Export,
Settings.

- **Power** — energy by source, power over the period with zoom and pan, energy per day,
  battery charge, and a baseline card comparing before and after the compressor product
  was installed on 16 Nov 2026. The baseline is either automatic (the average of days with
  at least 90 % coverage) or typed in by hand as kWh/day. Baseline from/until and compare
  from/until dates. Daily stacked solar against grid. Everything in kWh/day.
- **Control** — cool room controls, and the gas node step timings: valve 1/2/3 open and
  fan-only purge, all-off, between rounds, three time windows, and a power estimate for a
  12 V system with a 50 Ah battery and a 155 W panel. Timings go out on
  `Gas_Sensor_Main_Mitr_Phol_2_set`; the node answers on `..._cfg`. Commands need the
  control password.
- **Sign-in** — checked on the server. Every `/api/` address needs the session cookie, so
  the data is not readable without signing in. Change the login with
  `python3 coolroom_api.py --set-web-login`.
- **VOC** — reads `VOC_SGX(ppm)` from the SGX_EVAL_EC board with a PS4-VOC-1000 cell. The
  older TB200B column was taken off the dashboard on 8 Dec 2026; it stays in the CSV files.

## Deploying

Run on the server. Both files come from `main`, and the previous pair is kept as `.bak`.

```sh
cd ~/coolroom_web && cp index.html idx.bak && cp coolroom_api.py api.bak && \
B=https://raw.githubusercontent.com/Iamam361/Coolroom-Dashboard/main/Server && \
curl -fsSo index.html $B/index.html && curl -fsSo coolroom_api.py $B/coolroom_api.py && \
ls -l index.html coolroom_api.py && sudo systemctl restart coolroom; sleep 4; \
systemctl is-active coolroom
```

Going back:

```sh
cd ~/coolroom_web && cp idx.bak index.html && cp api.bak coolroom_api.py && \
sudo systemctl restart coolroom
```

An older version can be fetched the same way by putting a commit id in place of `main`.

## How to work on this

- Never type passwords. The owner signs in to AWS, Node-RED and the dashboard.
- No passwords or keys in this repository, and none in Node-RED function nodes.
- Someone else's work is on the same server and in the same Node-RED. Leave it alone.
- Do not stop or reboot the instance, and do not run `apt upgrade`.
- Test on a local copy before uploading.
- Always give the terminal command alongside any change.

## The interface

- One single-page app. `Server/index.html` holds the markup, the CSS and the JavaScript
  together: no build step, no framework, no separate source files. Plain JavaScript in the
  existing style (`var`, named functions, no modules). Edit `index.html` directly.
- Outside libraries, from cdnjs: Chart.js 4.4.1, chartjs-plugin-zoom 2.2.0, hammer.js
  2.0.8, ExcelJS 4.4.0. Everything else is hand written.
- Navigation is an icon rail down the left with hash routing: `#overview`, `#detail`
  (shown as "View graph"), `#power`, `#control`, `#calc`, `#alarms`, `#report`, `#export`,
  `#settings`. Each page is a container with the id `v-<page>`.
- Theming is CSS variables only: `--bg --panel --panel2 --line --hover --tx --tx2 --tx3
  --accent --ok --warn --err --grid --tick --in --out --rail --font --fsk --numk --tdur`.
  Never hard-code a colour, or themes break.
- Settings offers 16 themes, light and dark (Orchid, Sunset, Meadow, Lagoon, Mulberry,
  Carnival, Ember, Cobalt, Amethyst, Mariner, Periwinkle, Fuchsia, Slate, Blossom,
  Marigold, Beacon), ten fonts plus the system one (Plus Jakarta Sans by default, Noto
  Sans Thai for Thai), text and number size, and animation speed. Its sections are
  Connection, Appearance, Text & fonts, Charts, Data, Account, Activity log.
- Building blocks: `.card` for every panel (`.pad` padded, `.ch` for a chart), `.sect` for
  a section heading, `.toolbar` for a row of inputs each with a small label above,
  `.tiles`/`.tile` for the big value cards (icon, unit badge, value, sparkline, "last 6
  hours", "Open →"), `.chip` for filter buttons, `.cv` as the fixed-height chart wrapper,
  plain tables for statistics and limits.
- Conventions: show the unit beside every number; an em dash means no reading; small grey
  text under a control explains it; diagnostic channels stay hidden until the Diagnostics
  chip is pressed; date boxes wait until the date is finished before reloading.
- Wording is plain English, short sentences, and gives the reason rather than only the
  setting.
- Appearance and page state are per browser in `localStorage`: `coolroom_theme_v3`,
  `coolroom_v2`, `coolroom_power_v1`, `coolroom_colorsets_v1`, `coolroom_swatches_v1`,
  `coolroom_auth_v1`. None of it is stored on the server.
- The page asks `/api/rooms` for the room and channel list, so adding a channel is usually
  a change in `coolroom_api.py`, not in `index.html`.

## Still open

- **Gas node probes.** `prb_v1`, `prb_v2` and `prb_v3` send the text `No device` in every
  message, so Probe 1, 2 and 3 on the dashboard are empty. The one-wire bus on the Arduino
  Mega is finding no sensors at all, which points at the data pin, the 4.7 kΩ pull-up or
  the probe ground rather than at the software.
- **Gas timings not confirmed.** The node has not answered on `..._cfg` yet, so the
  Control page shows "Not reported" and the boxes show the last known values. That waits
  on the new sketch.
- **VOC zero point.** The SGX cell reads about −0.05 ppm in clean air. Normal for a new
  cell, but it could use a zero offset.
- **Not enough days after the install.** Only one or two whole days exist after 16 Nov, so
  the before and after power comparison is not reliable yet. The baseline before it has 26
  whole days, 18 Sep to 13 Oct.
- **Cold room probes are duplicates.** Probe 1 and Probe 2 repeat Inside temperature and
  Evaporator coil.

## In progress — sensor health check on the gas node

The node only reports when a round reaches a valve, so a dead sensor can go unnoticed for
minutes and the status lamps on the box (green on Mega D48, red on D47) are slow to react.
Two parts, both sending the same status message:

1. **Manual button.** A "Check sensors" button on the Control page sends a command over
   MQTT. The node reads every sensor straight away and publishes the result, so OK or
   Fault shows in a few seconds instead of waiting for the round.
2. **Automatic every 15 s.** A second, separate timer on the node reads the sensors only
   and publishes their status. No valve and no fan, so it costs almost no power and it
   never disturbs the gas round, which keeps its own timings. The dashboard tiles stay
   live and the lamp reacts within 15 seconds.

The button only forces an early copy of the same message. The interval should be settable
from the dashboard like the other timings.

Worth settling early: a check every 15 s is about 5,760 messages a day. Keeping the status
on its own topic, apart from the reading topic the CSV writer listens to, stops the data
files growing for no reason.

Not finished. Do not assume the node answers these commands until the new sketch is on the
Mega.
