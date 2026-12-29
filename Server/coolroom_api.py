#!/usr/bin/env python3
"""
coolroom_api.py — read-only HTTP API over the Node-RED CSV files.

Serves every room listed in ROOMS below. Reads the data files, never writes them.
Python standard library only, no packages to install.

The cool room can also be controlled (pump, valve, fan) over MQTT. Commands
need the control password, which is checked here on the server and stored
only as a salted hash in control.json next to this file. Set it with:
    python3 coolroom_api.py --set-control-password
Without control.json the controls stay switched off.

Endpoints
  Every /api/ address needs the dashboard sign-in (cookie), except:
  POST /api/auth/login  {"user","password","remember"}    -> sets the session cookie
  POST /api/auth/logout                                   -> ends it
  GET  /api/auth/me                                       -> who is signed in (401 if nobody)
  Set the username/password on the server: python3 coolroom_api.py --set-web-login

  GET /api/rooms                                          -> room list + channel definitions
  GET /api/days?room=<id>                                 -> ["2026-11-05", ...]
  GET /api/latest?room=<id>                               -> newest reading
  GET /api/readings?room=<id>&from=<ms>&to=<ms>&max=<n>   -> readings in a time range
  GET /                                                   -> index.html from this folder
  GET  /api/control/state?room=<id>                       -> device state (no password)
  POST /api/control/unlock   {"password": "..."}          -> {"token": ...} for 30 min
  POST /api/control/lock     {"token": "..."}             -> ends the token early
  POST /api/control/cmd      {"token", "cmd", "value"}    -> sends one command
  GET  /api/control/auto?room=<id>                        -> the ESP32's Auto settings
  POST /api/control/auto     {"token", "cfg"}             -> checks them, sends them to the ESP32
  POST /api/control/timings  {"room", "token", "cfg"}     -> gas node step timings (retained MQTT)
  POST /api/control/check    {"room"}                     -> asks the gas node for its sensor states now

`room` defaults to the first room, so older clients keep working.

Config via environment variables:
  COOLROOM2_DATA folder for the cool room  (default /var/snap/node-red/common/Cool-Room/log)
  GAS_DATA       folder for the gas sensor (default /var/snap/node-red/common/Mitr_Phol_Gas_Sensor)
  COOLROOM_PORT  port to listen on         (default 8080)
  COOLROOM_TZ    hours ahead of UTC in the CSV timestamps (default 7 = Bangkok)
  COOLROOM_MQTT_HOST / COOLROOM_MQTT_PORT   broker (default broker.mqtt.cool:1883)
  COOLROOM_MQTT_BASE                        topic base (default Sensor_THV_Cool_Room_V2)
  GAS_MQTT_TOPIC                            gas node data topic (default Gas_Sensor_Main_Mitr_Phol_2);
                                            timings go out on <topic>_set, the node answers on <topic>_cfg
"""

import csv, io, json, os, re, sys, threading, socket, time, secrets, hashlib, hmac, getpass, struct
import smtplib
from email.message import EmailMessage
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

PORT = int(os.environ.get("COOLROOM_PORT", "8080"))
TZ   = timezone(timedelta(hours=float(os.environ.get("COOLROOM_TZ", "7"))))
HERE = os.path.dirname(os.path.abspath(__file__))

COOLROOM_DIR = os.environ.get("COOLROOM2_DATA", "/var/snap/node-red/common/Cool-Room/log")
GAS_DIR      = os.environ.get("GAS_DATA",      "/var/snap/node-red/common/Mitr_Phol_Gas_Sensor")
# Deye solar and the CORNTROL cold room arrive only as MQTT messages (Node-RED
# keeps no file of them), so this server writes its own daily files for them.
FEED_DIR     = os.environ.get("COOLROOM_FEEDS", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
SOLAR_DIR    = os.path.join(FEED_DIR, "solar")
CORNTROL_DIR = os.path.join(FEED_DIR, "corntrol")
# past days fetched by the "History import" buttons in Node-RED
HIST_DIR     = os.environ.get("COOLROOM_HISTORY", "/var/snap/node-red/common/History")


def ch(key, col, label, unit, dec=2, **kw):
    """One channel: key is what the web page uses, col is the CSV header."""
    d = {"key": key, "col": col, "label": label, "unit": unit, "dec": dec}
    d.update(kw)
    return d


# --------------------------------------------------------------------------
# Rooms. Adding a third sensor means adding one entry here and nothing else.
# --------------------------------------------------------------------------
ROOMS = [
    {
        "id": "coolroom",
        "name": "Cool room",
        "short": "Cool room",
        "dir": COOLROOM_DIR,
        # the cool room work has three data sources (as in Node-RED) plus a
        # combined view; the page offers them as one room with a source picker
        "family": [
            {"id": "coolroom", "label": "Main measuring"},
            {"id": "solar",    "label": "Solar cell (Deye)"},
            {"id": "corntrol", "label": "Cold room (CORNTROL)"},
            {"id": "coolmix",  "label": "Combine"},
        ],
        # Node-RED flow "CoolRoom" (ESP32, topic Sensor_THV_Cool_Room_V2):
        # one file per day, coolroom_2026-11-27.csv, Thai headers, BOM first
        "re": re.compile(r"^coolroom_(\d{4}-\d{2}-\d{2}).*\.csv$"),
        # key = what the page uses, col = the CSV header, esp = the name in the ESP32's MQTT message
        "channels": [
            ch("T_fan",   "T_หลังพัดลม",   "Temperature — after fan",        "°C", 1, esp="T_in"),
            ch("H_fan",   "H_หลังพัดลม",   "Humidity — after fan",           "%RH", 1, esp="H_in"),
            ch("T_pad",   "T_หลังรังผึ้ง", "Temperature — after cooling pad", "°C", 1, esp="T_out_1"),
            ch("H_pad",   "H_หลังรังผึ้ง", "Humidity — after cooling pad",    "%RH", 1, esp="H_out_1"),
            ch("T_comp",  "T_หลังคอม",     "Temperature — after compressor",  "°C", 1, esp="T_out_2"),
            ch("H_comp",  "H_หลังคอม",     "Humidity — after compressor",     "%RH", 1, esp="H_out_2"),
            ch("T_start", "T_ต้น",         "Temperature — start",             "°C", 1, esp="T_out_3"),
            ch("H_start", "H_ต้น",         "Humidity — start",                "%RH", 1, esp="H_out_3"),
            ch("T_mid",   "T_กลาง",        "Temperature — middle",            "°C", 1, esp="T_out_4"),
            ch("H_mid",   "H_กลาง",        "Humidity — middle",               "%RH", 1, esp="H_out_4"),
            ch("T_end",   "T_ปลาย",        "Temperature — end",               "°C", 1, esp="T_out_5"),
            ch("H_end",   "H_ปลาย",        "Humidity — end",                  "%RH", 1, esp="H_out_5"),
            # the three wall sensors the Node-RED flow started logging in December
            ch("wall_1", "T_wall_1", "Wall temperature 1", "°C", 1),
            ch("wall_2", "T_wall_2", "Wall temperature 2", "°C", 1),
            ch("wall_3", "T_wall_3", "Wall temperature 3", "°C", 1),
            ch("V_fan",   "V_หลังพัดลม", "Air velocity — after fan", "m/s", 2, esp="V_in_1"),
            ch("V_start", "V_ต้น",       "Air velocity — start",     "m/s", 2, esp="V_in_2"),
            ch("V_mid",   "V_กลาง",      "Air velocity — middle",    "m/s", 2, esp="V_out_1"),
            ch("V_end",   "V_ปลาย",      "Air velocity — end",       "m/s", 2, esp="V_out_3"),
            ch("flow",  "Flow_rate",     "Water flow rate", "",    2, esp="Flow_R"),
            ch("volt",  "ERG_Meter_V",   "Voltage",         "V",   1, esp="ERG_V"),
            ch("amp",   "ERG_Meter_A",   "Current",         "A",   2, esp="ERG_A"),
            ch("watt",  "ERG_Meter_W",   "Power",           "W",   0, esp="ERG_W"),
            ch("kwh",   "ERG_Meter_kWh", "Energy",          "kWh", 2, esp="ERG_kWh"),
            ch("solar_wm2", "Solar_Wm2", "Solar irradiance", "W/m\u00b2", 0),
            ch("fan_speed", "Fan_Speed",   "Fan speed",   "%", 0, esp="Fan_S"),
            ch("valve_s",   "สถานะวาล์ว",  "Water valve", "",  0, esp="Valve_S", state=True),
            ch("float_s",   "สถานะลูกลอย", "Water level (float)", "", 0, esp="Float_V", state=True,
               on="Water", off="No water"),
            ch("pump_s",    "สถานะปั๊ม",   "Pump",        "",  0, esp="Pump_S", state=True),
        ],
        # temperature and humidity measured by one sensor: a reading of exactly
        # 0 °C together with exactly 0 %RH is a failed read, not a measurement
        "zero_pairs": [["T_fan", "H_fan"], ["T_pad", "H_pad"], ["T_comp", "H_comp"],
                       ["T_start", "H_start"], ["T_mid", "H_mid"], ["T_end", "H_end"]],
        "groups": [
            {"id": "T", "title": "Temperature", "short": "Temp", "unit": "°C", "dec": 1,
             "icon": "i-temp", "cls": "temp",
             "series": [{"k": "T_fan", "label": "After fan"}, {"k": "T_pad", "label": "After pad"},
                        {"k": "T_comp", "label": "After comp."}, {"k": "T_start", "label": "Start"},
                        {"k": "T_mid", "label": "Middle"}, {"k": "T_end", "label": "End"}]},
            {"id": "H", "title": "Humidity", "short": "Hum", "unit": "%RH", "dec": 1,
             "icon": "i-drop", "cls": "hum",
             "series": [{"k": "H_fan", "label": "After fan"}, {"k": "H_pad", "label": "After pad"},
                        {"k": "H_comp", "label": "After comp."}, {"k": "H_start", "label": "Start"},
                        {"k": "H_mid", "label": "Middle"}, {"k": "H_end", "label": "End"}]},
            {"id": "V", "title": "Air velocity", "short": "Vel", "unit": "m/s", "dec": 2,
             "icon": "i-wind", "cls": "vel",
             "series": [{"k": "V_fan", "label": "After fan"}, {"k": "V_start", "label": "Start"},
                        {"k": "V_mid", "label": "Middle"}, {"k": "V_end", "label": "End"}]},
            {"id": "FLOW", "title": "Water flow rate", "short": "Flow", "unit": "", "dec": 2,
             "icon": "i-drop", "cls": "vel", "series": [{"k": "flow", "label": "Flow"}]},
            {"id": "PWR", "title": "Power", "short": "Power", "unit": "W", "dec": 0,
             "icon": "i-flame", "cls": "gas1", "series": [{"k": "watt", "label": "Power"}]},
            {"id": "KWH", "title": "Energy", "short": "Energy", "unit": "kWh", "dec": 2,
             "icon": "i-flame", "cls": "gas1", "series": [{"k": "kwh", "label": "Energy"}]},
            {"id": "VOLT", "title": "Voltage", "short": "Volt", "unit": "V", "dec": 1,
             "icon": "i-flame", "cls": "gas4", "diag": True, "series": [{"k": "volt", "label": "Voltage"}]},
            {"id": "AMP", "title": "Current", "short": "Amp", "unit": "A", "dec": 2,
             "icon": "i-flame", "cls": "gas4", "diag": True, "series": [{"k": "amp", "label": "Current"}]},
            {"id": "FAN", "title": "Fan speed", "short": "Fan", "unit": "%", "dec": 0,
             "icon": "i-wind", "cls": "vel", "series": [{"k": "fan_speed", "label": "Fan speed"}]},
            {"id": "EQ", "title": "Pump, valve and water level", "short": "Equipment", "unit": "", "dec": 0,
             "icon": "i-sliders", "cls": "gas3", "state": True,
             "series": [{"k": "pump_s", "label": "Pump"}, {"k": "valve_s", "label": "Valve"},
                        {"k": "float_s", "label": "Water level"}]},
            {"id": "WALL", "title": "Wall temperature", "short": "Wall", "unit": "°C", "dec": 1,
             "icon": "i-temp", "cls": "temp", "optional": True,
             "series": [{"k": "wall_1", "label": "Wall 1"}, {"k": "wall_2", "label": "Wall 2"},
                        {"k": "wall_3", "label": "Wall 3"}]},
            {"id": "SUN", "title": "Solar irradiance", "short": "Sun", "unit": "W/m\u00b2", "dec": 0,
             "icon": "i-bolt", "cls": "gas5", "optional": True,
             "series": [{"k": "solar_wm2", "label": "Irradiance"}]},
        ],
        "psychro": [
            {"id": "fan",   "name": "After fan",        "t": "T_fan",   "rh": "H_fan"},
            {"id": "pad",   "name": "After cooling pad","t": "T_pad",   "rh": "H_pad"},
            {"id": "comp",  "name": "After compressor", "t": "T_comp",  "rh": "H_comp"},
            {"id": "start", "name": "Start",            "t": "T_start", "rh": "H_start"},
            {"id": "mid",   "name": "Middle",           "t": "T_mid",   "rh": "H_mid"},
            {"id": "end",   "name": "End",              "t": "T_end",   "rh": "H_end"},
        ],
        "combo": {
            "axes": [
                {"id": "y1", "title": "Temperature (\u00b0C)", "unit": "\u00b0C", "side": "left"},
                {"id": "y2", "title": "Humidity (%RH)",          "unit": "%RH",     "side": "right"},
                {"id": "y3", "title": "Air velocity (m/s)",      "unit": "m/s",     "side": "right"},
            ],
            "series": [
                {"k": "T_fan",   "label": "Temperature \u2014 after fan",  "short": "T fan",   "axis": "y1"},
                {"k": "T_pad",   "label": "Temperature \u2014 after pad",  "short": "T pad",   "axis": "y1"},
                {"k": "T_comp",  "label": "Temperature \u2014 after comp.","short": "T comp",  "axis": "y1"},
                {"k": "T_start", "label": "Temperature \u2014 start",      "short": "T start", "axis": "y1"},
                {"k": "T_mid",   "label": "Temperature \u2014 middle",     "short": "T mid",   "axis": "y1"},
                {"k": "T_end",   "label": "Temperature \u2014 end",        "short": "T end",   "axis": "y1"},
                {"k": "H_fan",   "label": "Humidity \u2014 after fan",     "short": "H fan",   "axis": "y2"},
                {"k": "H_pad",   "label": "Humidity \u2014 after pad",     "short": "H pad",   "axis": "y2"},
                {"k": "H_comp",  "label": "Humidity \u2014 after comp.",   "short": "H comp",  "axis": "y2"},
                {"k": "H_start", "label": "Humidity \u2014 start",         "short": "H start", "axis": "y2"},
                {"k": "H_mid",   "label": "Humidity \u2014 middle",        "short": "H mid",   "axis": "y2"},
                {"k": "H_end",   "label": "Humidity \u2014 end",           "short": "H end",   "axis": "y2"},
                {"k": "V_fan",   "label": "Air velocity \u2014 after fan", "short": "V fan",   "axis": "y3"},
            ],
        },
        # live state and commands over MQTT; see the CONTROL section below
        "control": {"base": os.environ.get("COOLROOM_MQTT_BASE", "Sensor_THV_Cool_Room_V2")},
    },
    {
        "id": "gas",
        "name": "Mitr Phol gas sensor",
        "short": "Gas sensor",
        "dir": GAS_DIR,
        # step timings over MQTT; see GasDevice in the CONTROL section below
        "control": {"kind": "gas", "base": os.environ.get("GAS_MQTT_TOPIC", "Gas_Sensor_Main_Mitr_Phol_2")},
        # Gas_Sensor-2026-11-10.csv, "... (20.30).csv", "..._15.csv" — all of them
        "re": re.compile(r"^Gas_Sensor-(\d{4}-\d{2}-\d{2}).*\.csv$"),
        "channels": [
            ch("valve",   "Valve",               "Valve",                "",      0, meta=True),
            ch("round",   "Round",               "Round",                "",      0, meta=True),
            ch("co",      "CO(ppm)",             "Carbon monoxide",      "ppm",   2),
            ch("ch4l",    "CH4_Laser(%LEL)",     "Methane (laser)",      "%LEL",  2),
            ch("ch4m",    "CH4_MiCS(ppm)",       "Methane (MiCS)",       "ppm",   2),
            ch("o2",      "O2(%Vol)",            "Oxygen",               "%Vol",  2),
            ch("co2",     "CO2(ppm)",            "Carbon dioxide",       "ppm",   2),
            ch("etoh",    "EtOH(ppm)",           "Ethanol",              "ppm",   2),
            # VOC comes from the SGX_EVAL_EC board (PS4-VOC-1000 cell), which took
            # over from the TB200B on 2 Dec 2026; the old VOC(ppm) column is not shown
            ch("voc_sgx",  "VOC_SGX(ppm)",       "VOC",                  "ppm",   2),
            ch("voc_i",    "VOC_SGX_I(uA)",      "VOC sensor current",   "µA", 2, diag=True),
            ch("voc_t",    "VOC_SGX_Temp(C)",    "VOC sensor temp",      "°C", 2, diag=True),
            ch("temp",    "Temp_SHT31(C)",       "Temperature",          "°C", 2),
            ch("rh",      "RH(%)",               "Humidity",             "%",     2),
            ch("flow",    "Flow(m/s)",           "Flow",                 "m/s",   2),
            ch("p1",      "Probe_V1(C)",         "Probe 1",              "°C", 2, diag=True),
            ch("p2",      "Probe_V2(C)",         "Probe 2",              "°C", 2, diag=True),
            ch("p3",      "Probe_V3(C)",         "Probe 3",              "°C", 2, diag=True),
            ch("co_t",    "CO_Temp(C)",          "CO sensor temp",       "°C", 2, diag=True),
            ch("ch4l_t",  "CH4_Laser_Temp(C)",   "CH₄ laser temp",  "°C", 2, diag=True),
            ch("o2_t",    "O2_Temp(C)",          "O₂ sensor temp",  "°C", 2, diag=True),
            # ADDED 29/12/2026: the battery. Node-RED writes no voltage column,
            # so this one has no CSV header; readings() fills it from the
            # dashboard's own log. Everything else - charts, the Excel export,
            # alarms - then treats it like any other channel.
            ch("volt",    None,                  "Battery",              "V",   2),
            ch("etoh_v",  "EtOH_V(V)",           "Ethanol raw",          "V",     2, diag=True),
            ch("flow_v",  "Flow_V(V)",           "Flow raw",             "V",     2, diag=True),
            ch("ch4_err", "CH4_Laser_Err(code)", "CH₄ laser error", "code",  0, diag=True),
        ],
        "groups": [
            {"id": "CO",   "title": "Carbon monoxide", "short": "CO",    "unit": "ppm",  "dec": 2,
             "icon": "i-gas",  "cls": "gas1", "series": [{"k": "co",   "label": "CO"}]},
            {"id": "CH4",  "title": "Methane",         "short": "CH₄", "unit": "ppm", "dec": 2,
             "icon": "i-flame","cls": "gas2", "series": [{"k": "ch4m", "label": "MiCS (ppm)"}]},
            {"id": "CH4L", "title": "Methane, laser",  "short": "CH₄ laser", "unit": "%LEL", "dec": 2,
             "icon": "i-flame","cls": "gas2", "series": [{"k": "ch4l", "label": "Laser"}]},
            {"id": "O2",   "title": "Oxygen",          "short": "O₂", "unit": "%Vol", "dec": 2,
             "icon": "i-gas",  "cls": "gas3", "series": [{"k": "o2",  "label": "O₂"}]},
            {"id": "CO2",  "title": "Carbon dioxide",  "short": "CO₂", "unit": "ppm", "dec": 2,
             "icon": "i-gas",  "cls": "gas4", "series": [{"k": "co2", "label": "CO₂"}]},
            {"id": "ETOH", "title": "Ethanol",         "short": "EtOH",  "unit": "ppm",  "dec": 2,
             "icon": "i-gas",  "cls": "gas5", "series": [{"k": "etoh","label": "Ethanol"}]},
            {"id": "VOC",  "title": "VOC",             "short": "VOC",   "unit": "ppm",  "dec": 2,
             "icon": "i-gas",  "cls": "gas6", "series": [{"k": "voc_sgx", "label": "SGX"}]},
            {"id": "VOCI", "title": "VOC sensor current", "short": "VOC current", "unit": "µA",
             "dec": 2, "icon": "i-gas", "cls": "gas6", "diag": True,
             "series": [{"k": "voc_i", "label": "SGX"}]},
            {"id": "TEMP", "title": "Temperature",     "short": "Temp",  "unit": "°C", "dec": 2,
             "icon": "i-temp", "cls": "temp", "series": [{"k": "temp", "label": "SHT31"}]},
            {"id": "RH",   "title": "Humidity",        "short": "Hum",   "unit": "%",    "dec": 2,
             "icon": "i-drop", "cls": "hum",  "series": [{"k": "rh",  "label": "RH"}]},
            {"id": "FLOW", "title": "Flow",            "short": "Flow",  "unit": "m/s",  "dec": 2,
             "icon": "i-wind", "cls": "vel",  "series": [{"k": "flow","label": "Flow"}]},
            {"id": "BATT", "title": "Battery voltage",  "short": "Battery", "unit": "V", "dec": 2,
             "icon": "i-chart", "cls": "vel",
             "series": [{"k": "volt", "label": "Battery"}]},
            {"id": "PROBE", "title": "Probe temperatures", "short": "Probes", "unit": "°C", "dec": 2,
             "icon": "i-temp", "cls": "temp", "diag": True,
             "series": [{"k": "p1", "label": "Probe 1"}, {"k": "p2", "label": "Probe 2"},
                        {"k": "p3", "label": "Probe 3"}]},
            {"id": "STEMP", "title": "Sensor temperatures", "short": "Sensor temp", "unit": "°C", "dec": 2,
             "icon": "i-temp", "cls": "temp", "diag": True,
             "series": [{"k": "co_t", "label": "CO"}, {"k": "ch4l_t", "label": "CH₄ laser"},
                        {"k": "o2_t", "label": "O₂"}, {"k": "voc_t", "label": "VOC (SGX)"}]},
            {"id": "RAW", "title": "Raw voltages", "short": "Voltages", "unit": "V", "dec": 2,
             "icon": "i-gas", "cls": "gas6", "diag": True,
             "series": [{"k": "etoh_v", "label": "Ethanol"}, {"k": "flow_v", "label": "Flow"}]},
        ],
        # each round steps the valve through the sampling points, so a round
        # number lets two positions be compared at the same moment in the cycle
        "position": {"key": "valve", "label": "Position", "cycle": "round"},
        "psychro": [
            {"id": "s", "name": "Sample", "t": "temp", "rh": "rh"},
        ],
        "combo": {
            "axes": [
                {"id": "y1", "title": "Gases (ppm)",      "unit": "ppm",   "side": "left"},
                {"id": "y2", "title": "O\u2082 (%Vol)",   "unit": "%Vol",  "side": "right"},
                {"id": "y3", "title": "Temperature (\u00b0C)", "unit": "\u00b0C", "side": "right"},
            ],
            "series": [
                {"k": "co",   "label": "Carbon monoxide", "short": "CO",    "axis": "y1"},
                {"k": "ch4m", "label": "Methane (MiCS)",  "short": "CH\u2084", "axis": "y1"},
                {"k": "co2",  "label": "Carbon dioxide",  "short": "CO\u2082", "axis": "y1"},
                {"k": "etoh", "label": "Ethanol",         "short": "EtOH",  "axis": "y1"},
                {"k": "voc_sgx", "label": "VOC (SGX)",      "short": "VOC",   "axis": "y1"},
                {"k": "o2",   "label": "Oxygen",          "short": "O\u2082", "axis": "y2"},
                {"k": "temp", "label": "Temperature",     "short": "Temp",  "axis": "y3"},
            ],
        },
    },
    {
        "id": "corntrol",
        "name": "Cold room (CORNTROL)",
        "short": "Cold room",
        "hidden": True,
        "parent": "coolroom",
        "dir": CORNTROL_DIR,
        "extra_dirs": [os.path.join(HIST_DIR, "corntrol")],
        "re": re.compile(r"^corntrol_(\d{4}-\d{2}-\d{2}).*\.csv$"),   # _import files hold history
        # written by FeedLogger from topic Coldroom_Corntrol_V1 (Node-RED polls api.corntrol.com)
        "feed": {"topic": "Coldroom_Corntrol_V1", "prefix": "corntrol"},
        "channels": [
            ch("insideTemp", "insideTemp", "Inside temperature", "\u00b0C", 1),
            ch("evapCoil",   "evapCoil",   "Evaporator coil",    "\u00b0C", 1),
            ch("probe1",     "probe1",     "Probe 1",            "\u00b0C", 1),
            ch("probe2",     "probe2",     "Probe 2",            "\u00b0C", 1),
            ch("setPoint",   "setPoint",   "Set point",          "\u00b0C", 1),
            ch("power",      "power",      "Power",              "W", 0),
            ch("voltage",    "voltage",    "Voltage",            "V", 1),
            ch("current",    "current",    "Current",            "A", 2),
            ch("compressor", "compressor", "Compressor", "", 0, state=True),
            ch("fan",        "fan",        "Fan",        "", 0, state=True),
            ch("defrost",    "defrost",    "Defrost",    "", 0, state=True),
            ch("door",       "door",       "Door",       "", 0, state=True, on="Open", off="Closed"),
            ch("light",      "light",      "Light",      "", 0, state=True),
            ch("powerOn",    "powerOn",    "Unit power", "", 0, state=True),
            ch("alarm",      "alarm",      "Alarm",      "", 0, state=True, on="Alarm", off="OK"),
            ch("rssi",       "rssi",       "Wi-Fi signal", "dBm", 0, diag=True),
        ],
        "groups": [
            {"id": "CT", "title": "Temperature", "short": "Temp", "unit": "\u00b0C", "dec": 1,
             "icon": "i-temp", "cls": "temp",
             "series": [{"k": "insideTemp", "label": "Inside"}, {"k": "evapCoil", "label": "Evap. coil"},
                        {"k": "probe1", "label": "Probe 1"}, {"k": "probe2", "label": "Probe 2"},
                        {"k": "setPoint", "label": "Set point"}]},
            {"id": "CP", "title": "Power", "short": "Power", "unit": "W", "dec": 0,
             "icon": "i-flame", "cls": "gas1", "series": [{"k": "power", "label": "Power"}]},
            {"id": "CV", "title": "Voltage", "short": "Volt", "unit": "V", "dec": 1,
             "icon": "i-flame", "cls": "gas4", "diag": True, "series": [{"k": "voltage", "label": "Voltage"}]},
            {"id": "CA", "title": "Current", "short": "Amp", "unit": "A", "dec": 2,
             "icon": "i-flame", "cls": "gas4", "diag": True, "series": [{"k": "current", "label": "Current"}]},
            {"id": "CS", "title": "Compressor, fan, defrost, door", "short": "Equipment", "unit": "", "dec": 0,
             "icon": "i-sliders", "cls": "gas3", "state": True,
             "series": [{"k": "compressor", "label": "Compressor"}, {"k": "fan", "label": "Fan"},
                        {"k": "defrost", "label": "Defrost"}, {"k": "door", "label": "Door"},
                        {"k": "light", "label": "Light"}, {"k": "powerOn", "label": "Unit power"},
                        {"k": "alarm", "label": "Alarm"}]},
            {"id": "CR", "title": "Wi-Fi signal", "short": "Wi-Fi", "unit": "dBm", "dec": 0,
             "icon": "i-wind", "cls": "vel", "diag": True, "series": [{"k": "rssi", "label": "RSSI"}]},
        ],
    },
    {
        "id": "solar",
        "name": "Solar cell (Deye)",
        "short": "Solar cell",
        "hidden": True,                  # a source of the cool room, not a room of its own
        "parent": "coolroom",
        "dir": SOLAR_DIR,
        "extra_dirs": [os.path.join(HIST_DIR, "solar")],
        "re": re.compile(r"^solar_(\d{4}-\d{2}-\d{2}).*\.csv$"),
        "feed": {"topic": "Solar_Deye_Station_V1", "prefix": "solar"},
        "channels": [
            ch("generationPower",  "generationPower",  "Solar generation", "W", 0),
            ch("consumptionPower", "consumptionPower", "Plant load",       "W", 0),
            ch("gridPower",        "gridPower",        "Grid",             "W", 0),
            ch("purchasePower",    "purchasePower",    "Grid purchase",    "W", 0),
            ch("wirePower",        "wirePower",        "From grid (wire)", "W", 0),
            ch("batteryPower",     "batteryPower",     "Battery",          "W", 0),
            ch("chargePower",      "chargePower",      "Battery charge",   "W", 0),
            ch("dischargePower",   "dischargePower",   "Battery discharge","W", 0),
            ch("batterySOC",       "batterySOC",       "Battery charge level", "%", 0),
            ch("irradiateIntensity","irradiateIntensity","Irradiance",    "W/m\u00b2", 0),
        ],
        "groups": [
            {"id": "SP", "title": "Solar and load", "short": "Power", "unit": "W", "dec": 0,
             "icon": "i-bolt", "cls": "temp",
             "series": [{"k": "generationPower", "label": "Solar"}, {"k": "consumptionPower", "label": "Load"}]},
            {"id": "SG", "title": "Grid", "short": "Grid", "unit": "W", "dec": 0,
             "icon": "i-bolt", "cls": "hum",
             "series": [{"k": "purchasePower", "label": "Bought"}, {"k": "wirePower", "label": "From grid (wire)"},
                        {"k": "gridPower", "label": "Grid"}]},
            {"id": "SBP", "title": "Battery power", "short": "Battery", "unit": "W", "dec": 0,
             "icon": "i-bolt", "cls": "vel", "optional": True,
             "series": [{"k": "batteryPower", "label": "Battery"}, {"k": "chargePower", "label": "Charge"},
                        {"k": "dischargePower", "label": "Discharge"}]},
            {"id": "SB", "title": "Battery charge level", "short": "SOC", "unit": "%", "dec": 0,
             "icon": "i-bolt", "cls": "vel", "optional": True,
             "series": [{"k": "batterySOC", "label": "SOC"}]},
            {"id": "SI", "title": "Irradiance", "short": "Sun", "unit": "W/m\u00b2", "dec": 0,
             "icon": "i-temp", "cls": "temp", "series": [{"k": "irradiateIntensity", "label": "Irradiance"}]},
        ],
    },
]

BY_ID = {r["id"]: r for r in ROOMS}


# ---- "Combine": the three cool room sources as one virtual room ----------
# Keys are prefixed by source (m_ main, s_ solar, c_ cold room) so the page's
# combined chart can put any of them on one graph. Rows keep their own source
# times; a row carries only its own source's values.
MIX_MEMBERS = [("m_", "coolroom", "Main"), ("s_", "solar", "Solar"), ("c_", "corntrol", "Cold room")]


def _build_mix():
    chans, groups, pick = [], [], []
    for pre, rid, tag in MIX_MEMBERS:
        r = BY_ID[rid]
        for c in r["channels"]:
            d = dict(c)
            d["key"] = pre + c["key"]
            d["label"] = tag + " \u00b7 " + c["label"]
            chans.append(d)
        for g in r["groups"]:
            gg = dict(g)
            gg["id"] = pre + g["id"]
            gg["title"] = tag + " \u00b7 " + g["title"]
            gg["series"] = [dict(x, k=pre + x["k"]) for x in g["series"]]
            groups.append(gg)
    def short(k, txt):
        return {"k": k, "label": txt, "short": txt}
    return {
        "id": "coolmix", "name": "Cool room \u2014 combined", "short": "Combine",
        "hidden": True, "parent": "coolroom", "members": MIX_MEMBERS,
        "dir": FEED_DIR, "re": re.compile(r"^$"),
        "channels": chans, "groups": groups,
        "combo": {"axes": [], "series": [
            short("m_T_mid", "Cool room T"), short("c_insideTemp", "Cold room T"),
            short("s_generationPower", "Solar W"), short("c_power", "Cold room W")]},
    }


ROOMS.append(_build_mix())
BY_ID["coolmix"] = ROOMS[-1]

# ADDED 23/12/2026: a second service can serve one rig on its own port.
#   COOLROOM_ROOMS=coolroom     serve only these rooms (comma separated)
#   COOLROOM_READONLY=1         no Control page and no control API at all
# Both are off by default, so the main site is unchanged.
READONLY = os.environ.get("COOLROOM_READONLY") == "1"
_only = [x.strip() for x in os.environ.get("COOLROOM_ROOMS", "").split(",") if x.strip()]
if _only:
    _missing = [x for x in _only if x not in BY_ID]
    if _missing:
        sys.stderr.write("COOLROOM_ROOMS names no such room: %s\nknown rooms: %s\n"
                         % (", ".join(_missing), ", ".join(BY_ID)))
        sys.exit(1)
    ROOMS[:] = [r for r in ROOMS if r["id"] in _only]
    # a combined room reads its members through BY_ID, so drop it unless every
    # member survived the filter - otherwise the first page load raises KeyError
    _kept = {r["id"] for r in ROOMS}
    _lost = [r["id"] for r in ROOMS
             if r.get("members") and not all(m in _kept for _, m, _ in r["members"])]
    if _lost:
        ROOMS[:] = [r for r in ROOMS if r["id"] not in _lost]
        print("  note      %s needs %s - left out"
              % (", ".join(_lost),
                 ", ".join(sorted({m for r in BY_ID.values() if r.get("members")
                                   for _, m, _ in r["members"]}))), flush=True)
    BY_ID = {r["id"]: r for r in ROOMS}
if READONLY:
    # dropping "control" is what actually closes it: no device is built, so no
    # MQTT control connection is opened, room_public reports control: false and
    # the page hides its Control button. The guard below is the belt and braces.
    for _r in ROOMS:
        _r.pop("control", None)
_cache: dict = {}                     # (room_id, day) -> (stamp, rows)
_lock = threading.Lock()


def pick_room(q):
    rid = (q.get("room", [None])[0] or "").strip()
    return BY_ID.get(rid) or ROOMS[0]


def files_for(room):
    """{day: [paths]} — a day can have several files when Node-RED is redeployed."""
    out = {}
    # files are merged in this order and a later file wins at the same
    # instant, so imported history comes first and the live log last
    for i, d in enumerate(list(room.get("extra_dirs", [])) + [room["dir"]]):
        try:
            names = sorted(os.listdir(d))
        except OSError:
            continue
        for n in names:
            m = room["re"].match(n)
            if m:
                out.setdefault(m.group(1), []).append(os.path.join(d, n))
    return out


def list_days(room):
    if room.get("members"):
        return sorted(set().union(*(files_for(BY_ID[m]).keys() for _, m, _ in room["members"])))
    return sorted(files_for(room).keys())


def _parse_file(path, day, room):
    """One CSV -> [{t: epoch_ms, <key>: float|None, ...}]."""
    rows = []
    chans = room["channels"]
    with open(path, newline="", encoding="utf-8-sig", errors="replace") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration:
            return rows
        # Columns are matched by header name, so a reorder in Node-RED cannot
        # silently shift every value into the wrong field. The first two
        # columns are date and time, whatever they are called (they are Thai).
        pos = {}
        for i, name in enumerate(header):
            pos[name.strip()] = i
        idx = {c["key"]: pos.get(c["col"]) for c in chans}

        for raw in reader:
            if len(raw) < 2:
                continue
            d = (raw[0] or day).strip()
            t = (raw[1] or "").strip()
            if not t:
                continue
            dt = None
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
                try:
                    dt = datetime.strptime(f"{d} {t}", fmt)
                    break
                except ValueError:
                    pass
            if dt is None:
                continue
            rec = {"t": int(dt.replace(tzinfo=TZ).timestamp() * 1000)}
            has_value = False
            for c in chans:
                i = idx.get(c["key"])
                val = None
                if i is not None and i < len(raw):
                    s = raw[i].strip()
                    if s != "":
                        try:
                            val = float(s)
                            if not c.get("meta"):
                                has_value = True
                        except ValueError:
                            # "No device" and friends: the channel is simply absent
                            val = None
                rec[c["key"]] = val
            for tk, hk in room.get("zero_pairs", ()):
                if rec.get(tk) == 0 and rec.get(hk) == 0:
                    rec[tk] = rec[hk] = None
            if has_value:
                rows.append(rec)
    return rows


def _mix_day(room, day):
    out = []
    for pre, mid, _ in room["members"]:
        for r in load_day(BY_ID[mid], day):
            rec = {"t": r["t"], "_src": mid}
            for k, v in r.items():
                if k != "t":
                    rec[pre + k] = v
            out.append(rec)
    out.sort(key=lambda r: r["t"])
    return out


def load_day(room, day):
    """Merged rows for one day, re-read only when a file changes on disk."""
    if room.get("members"):
        return _mix_day(room, day)
    paths = files_for(room).get(day, [])
    if not paths:
        return []
    stamp = []
    for p in paths:
        try:
            st = os.stat(p)
            stamp.append((p, st.st_mtime, st.st_size))
        except OSError:
            pass
    stamp = tuple(stamp)
    ck = (room["id"], day)
    with _lock:
        hit = _cache.get(ck)
        if hit and hit[0] == stamp:
            return hit[1]

    merged = {}
    for p in paths:
        try:
            for r in _parse_file(p, day, room):
                # later files win for the same instant: they are the newer run
                merged[r["t"]] = r
        except OSError:
            continue
    rows = [merged[k] for k in sorted(merged)]
    if room["id"] == "solar":
        rows = [r for r in rows if not _solar_dead(r)]
    with _lock:
        _cache[ck] = (stamp, rows)
    return rows


def days_between(room, from_ms, to_ms):
    start = datetime.fromtimestamp(from_ms / 1000, TZ).date() - timedelta(days=1)
    end   = datetime.fromtimestamp(to_ms   / 1000, TZ).date() + timedelta(days=1)
    have, out, cur = set(list_days(room)), [], start
    while cur <= end:
        s = cur.isoformat()
        if s in have:
            out.append(s)
        cur += timedelta(days=1)
    return out


def thin(rows, n):
    if n <= 0 or len(rows) <= n:
        return rows
    if n == 1:
        return rows[:1]
    step = (len(rows) - 1) / (n - 1)
    return [rows[round(i * step)] for i in range(n)]


def thin_by_position(rows, n, pos_key):
    """Thin without destroying the valve mix.

    The valves take turns, so the rows arrive as 1,2,3,1,2,3,... A plain
    uniform stride lands on the same valve over and over: at a stride of 3
    it keeps one valve and throws the other two away completely. So each
    valve is thinned on its own and the results merged back in time order.
    """
    if n <= 0 or len(rows) <= n or not pos_key:
        return thin(rows, n)

    groups = {}
    for r in rows:
        groups.setdefault(r.get(pos_key), []).append(r)
    if len(groups) < 2:
        return thin(rows, n)

    share = max(1, n // len(groups))
    out = []
    for g in groups.values():
        out.extend(thin(g, share))
    out.sort(key=lambda r: r["t"])
    return out


def readings(room, from_ms, to_ms, max_points):
    out = []
    for day in days_between(room, from_ms, to_ms):
        for r in load_day(room, day):
            if from_ms <= r["t"] <= to_ms:
                out.append(r)
    out.sort(key=lambda r: r["t"])
    if room["id"] == "gas":
        fill_battery(out, from_ms, to_ms)
    pos = "_src" if room.get("members") else (room.get("position") or {}).get("key")
    return thin_by_position(out, max_points, pos), len(out)


def latest(room):
    if room.get("members"):
        rec = None
        for pre, mid, _ in room["members"]:
            r = latest(BY_ID[mid])
            if r:
                rec = rec or {"t": 0}
                rec["t"] = max(rec["t"], r["t"])
                for k, v in r.items():
                    if k != "t":
                        rec[pre + k] = v
        return rec
    for day in reversed(list_days(room)):
        rows = load_day(room, day)
        if rows:
            rec = rows[-1]
            if room["id"] == "gas":
                fill_battery([rec], rec["t"] - 7 * 86400_000, rec["t"] + 1000)
            return rec
    return None


def room_public(room):
    """What the web page needs to build itself. 'col' and 'dir' stay private."""
    return {
        "id": room["id"],
        "name": room["name"],
        "short": room["short"],
        "available": (any(os.path.isdir(BY_ID[m]["dir"]) for _, m, _ in room["members"])
                      if room.get("members") else os.path.isdir(room["dir"])),
        "parent": room.get("parent"),
        "virtual": bool(room.get("members")),
        "family": room.get("family"),
        "channels": [{k: v for k, v in c.items() if k not in ("col", "esp")} for c in room["channels"]],
        "control": bool(room.get("control")),
        "control_kind": (room.get("control") or {}).get("kind", "coolroom") if room.get("control") else None,
        "hidden": bool(room.get("hidden")),
        "groups": room["groups"],
        "combo": room.get("combo"),
        "position": room.get("position"),
        "psychro": room.get("psychro"),
    }


# ==========================================================================
# CONTROL — a small MQTT client (standard library only) for the cool room
# ESP32, plus the password check for commands.
# ==========================================================================
MQTT_HOST = os.environ.get("COOLROOM_MQTT_HOST", "broker.mqtt.cool")
MQTT_PORT = int(os.environ.get("COOLROOM_MQTT_PORT", "1883"))

# The gas node may live on a different broker from the cool room, so it can be
# moved to our own Mosquitto without touching the cool room. Written by
# --set-gas-broker; if there is no file and no environment override, the gas
# node just uses the same broker as everything else.
# data/ is the only place the service may write (see ReadWritePaths in
# coolroom.service), so the file lives there like web_sessions.json. Older
# installs kept it beside the program; that copy is still read, once.
GAS_BROKER_FILE = os.path.join(FEED_DIR, "gas_broker.json")
# ADDED 22/12/2026: the battery log. The gas room's readings CSV is written by
# Node-RED and has no voltage column, so the dashboard keeps its own small log
# of the MAX471 voltage that arrives in every status message. data/ is the only
# folder the service may write.
GAS_BATT_FILE  = os.path.join(FEED_DIR, "gas_battery.csv")
GAS_BATT_EVERY = 120            # s between logged points - the node speaks far more often
GAS_BATT_KEEP  = 30 * 86400     # drop points older than 30 days
GAS_BATT_TRIM  = 500            # rows written between tidy-ups
GAS_BROKER_OLD  = os.path.join(HERE, "gas_broker.json")


GAS_MODES = ("shared", "own", "both")


def gas_broker():
    """How the gas node is reached: (mode, host, port, user, password).

    mode "shared" uses the same broker as everything else, "own" uses the
    private one below, "both" listens on the two at once. "both" is what makes
    moving the node painless: whichever broker the board is flashed for, the
    readings arrive, so there is no moment when they are lost."""
    mode, host, port, user, password = "shared", "", 1883, "", ""
    c = {}
    for path in (GAS_BROKER_FILE, GAS_BROKER_OLD):
        try:
            with open(path, encoding="utf-8") as fh:
                c = json.load(fh)
            break
        except (OSError, ValueError):
            continue
    try:
        if c.get("host"):
            host = str(c["host"])
            port = int(c.get("port") or 1883)
            user, password = str(c.get("user") or ""), str(c.get("password") or "")
            mode = "own"                      # files written before modes existed
        if str(c.get("mode") or "") in GAS_MODES:
            mode = str(c["mode"])
    except (AttributeError, ValueError, TypeError):
        pass
    host = os.environ.get("GAS_MQTT_HOST", host)
    port = int(os.environ.get("GAS_MQTT_PORT", port))
    user = os.environ.get("GAS_MQTT_USER", user)
    password = os.environ.get("GAS_MQTT_PASS", password)
    if os.environ.get("GAS_MQTT_MODE") in GAS_MODES:
        mode = os.environ["GAS_MQTT_MODE"]
    if not host:
        mode = "shared"                       # nothing to switch to
    return mode, host, port, user, password


def gas_broker_save(mode, host, port, user, password):
    """Write the file. An empty password keeps the one already stored."""
    if mode not in GAS_MODES:
        raise ValueError("mode must be one of " + ", ".join(GAS_MODES))
    host = str(host or "").strip()
    if mode != "shared" and not host:
        raise ValueError("give the broker address, or choose the shared broker")
    try:
        port = int(port or 1883)
    except (TypeError, ValueError):
        raise ValueError("the port must be a number")
    if not 1 <= port <= 65535:
        raise ValueError("the port must be between 1 and 65535")
    if not password:
        password = gas_broker()[4]            # keep what is already saved
    body = {"mode": mode, "host": host, "port": port,
            "user": str(user or ""), "password": password}
    try:
        with open(GAS_BROKER_FILE, "w", encoding="utf-8") as fh:
            json.dump(body, fh)
        os.chmod(GAS_BROKER_FILE, 0o600)
    except OSError as e:
        raise ValueError(
            "could not save it on the server (%s). The service may only write "
            "inside %s - check ReadWritePaths in coolroom.service." % (e, FEED_DIR))
    return body


class MqttGroup:
    """One or more connections treated as a single one.

    Only one broker carries the node's traffic at a time, so listening on both
    does not double anything up."""

    def __init__(self, conns):
        self.conns = list(conns)              # every connection, parked or not

    @property
    def live(self):
        return [c for c in self.conns if c.wanted]

    @property
    def connected(self):
        return any(c.connected for c in self.live)

    @property
    def error(self):
        for c in self.live:
            if not c.connected and c.error:
                return ("%s: %s" % (c.label, c.error)) if len(self.live) > 1 else c.error
        return ""

    def start(self):
        for c in self.conns:
            c.start()

    def publish(self, topic, payload, retain=False):
        ok = False
        for c in self.live:
            if c.connected and c.publish(topic, payload, retain):
                ok = True
        return ok
CONTROL_FILE = os.path.join(HERE, "control.json")
CONTROL_LOG  = os.path.join(HERE, "control.log")
AUTO_CACHE   = os.path.join(HERE, "auto_settings.json")   # last settings the ESP32 reported
TOKEN_TTL    = 30 * 60          # an unlock lasts 30 minutes, renewed by use
ONLINE_GRACE = 150              # seconds of silence before the ESP32 counts as offline


def _rl(n):
    """MQTT 'remaining length' encoding."""
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _str(s):
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def parse_kv(payload):
    """'a=1,b=null,mode=manual' -> {'a': 1.0, 'b': None, 'mode': 'manual'} (the ESP32's format)."""
    out = {}
    for part in str(payload).split(","):
        if "=" not in part:
            continue
        k, v = part.split("=", 1)
        k, v = k.strip(), v.strip()
        if not k:
            continue
        if v in ("", "null"):
            out[k] = None
        else:
            try:
                out[k] = float(v)
            except ValueError:
                out[k] = v
    return out


class Mqtt:
    """Keeps one connection to the broker, reconnecting by itself.

    MQTT 3.1.1, QoS 0 out; QoS 0/1/2 accepted in. Small on purpose: it only
    has to subscribe to a few topics and send short commands."""

    def __init__(self, host, port, topics, on_message, user="", password=""):
        self.host, self.port, self.topics, self.on_message = host, port, topics, on_message
        self.user, self.password = user or "", password or ""
        self.wanted = True          # False parks the connection without ending its thread
        self.label = ""
        self.sock = None
        self.wlock = threading.Lock()
        self.connected = False
        self.since = None
        self.error = ""
        self._pid = 0

    def _next_pid(self):
        self._pid = self._pid % 65535 + 1
        return self._pid

    def _write(self, data):
        with self.wlock:
            if not self.sock:
                raise OSError("not connected")
            self.sock.sendall(data)

    def publish(self, topic, payload, retain=False):
        body = _str(topic) + payload.encode("utf-8")
        try:
            self._write((b"\x31" if retain else b"\x30") + _rl(len(body)) + body)
            return True
        except OSError as e:
            self.error = str(e)
            return False

    def _connect(self):
        cid = "coolroom-dash-" + secrets.token_hex(4)
        s = socket.create_connection((self.host, self.port), timeout=10)
        flags = 0x02                                   # clean session
        if self.user:
            flags |= 0x80
            if self.password:
                flags |= 0x40
        vh = _str("MQTT") + bytes([4, flags]) + struct.pack("!H", 60)
        body = vh + _str(cid)
        if self.user:
            body += _str(self.user)
            if self.password:
                body += _str(self.password)
        s.sendall(b"\x10" + _rl(len(body)) + body)
        s.settimeout(10)
        hdr = s.recv(4)
        if len(hdr) < 4 or hdr[0] != 0x20 or hdr[3] != 0:
            s.close()
            why = {1: "broker wants a different MQTT version", 2: "client id refused",
                   3: "broker unavailable", 4: "wrong user name or password",
                   5: "not authorised"}.get(hdr[3] if len(hdr) >= 4 else -1)
            raise OSError("broker refused the connection: " + (why or repr(hdr)))
        sub = struct.pack("!H", self._next_pid()) + b"".join(_str(t) + b"\x00" for t in self.topics)
        s.sendall(b"\x82" + _rl(len(sub)) + sub)
        s.settimeout(1.0)
        self.sock = s

    def _packets(self, buf):
        """Split complete packets off the front of buf. Returns (packets, rest)."""
        out = []
        while len(buf) >= 2:
            mult, n, i = 1, 0, 1
            while True:
                if i >= len(buf):
                    return out, buf
                b = buf[i]
                n += (b & 0x7F) * mult
                mult *= 128
                i += 1
                if not b & 0x80:
                    break
                if i > 4:
                    raise OSError("bad packet length")
            if len(buf) < i + n:
                return out, buf
            out.append((buf[0], bytes(buf[i:i + n])))
            buf = buf[i + n:]
        return out, buf

    def start(self):
        # composition, not a Thread subclass: Thread has private names of its
        # own (_handle in Python 3.13) that a subclass must not overwrite
        threading.Thread(target=self.run, daemon=True, name="mqtt").start()

    def _on_packet(self, first, body):
        kind = first >> 4
        if kind == 3:                                     # PUBLISH
            qos = (first >> 1) & 3
            tl = struct.unpack("!H", body[:2])[0]
            topic = body[2:2 + tl].decode("utf-8", "replace")
            pos = 2 + tl
            if qos:
                pid = body[pos:pos + 2]
                pos += 2
                self._write((b"\x40" if qos == 1 else b"\x50") + b"\x02" + pid)
            payload = body[pos:].decode("utf-8", "replace")
            try:
                self.on_message(topic, payload)
            except Exception as e:
                sys.stderr.write(f"control: bad message on {topic}: {e!r}\n")
        elif kind == 6:                                   # PUBREL -> PUBCOMP
            self._write(b"\x70\x02" + body[:2])
        # CONNACK, SUBACK, PINGRESP, PUBACK: nothing to do

    def set_wanted(self, flag):
        """Park or resume this connection. Takes effect within a second."""
        if bool(flag) == self.wanted:
            return
        self.wanted = bool(flag)
        if not self.wanted:
            with self.wlock:
                try:
                    if self.sock:
                        self.sock.close()
                except OSError:
                    pass

    def run(self):
        delay = 2
        while True:
            if not self.wanted:
                self.connected = False
                time.sleep(1)
                delay = 2
                continue
            try:
                self._connect()
                self.connected, self.since, self.error, delay = True, time.time(), "", 2
                sys.stderr.write(f"control: connected to {self.host}:{self.port}\n")
                buf, last_ping = b"", time.time()
                while True:
                    if time.time() - last_ping > 25:
                        self._write(b"\xc0\x00")
                        last_ping = time.time()
                    if not self.wanted:
                        raise OSError("parked")
                    try:
                        chunk = self.sock.recv(4096)
                    except socket.timeout:
                        continue
                    if not chunk:
                        raise OSError("broker closed the connection")
                    pk, buf = self._packets(buf + chunk)
                    for first, body in pk:
                        self._on_packet(first, body)
            except Exception as e:
                self.error = str(e) or e.__class__.__name__
                if self.connected:
                    sys.stderr.write(f"control: disconnected: {self.error}\n")
            with self.wlock:
                try:
                    if self.sock:
                        self.sock.close()
                except OSError:
                    pass
                self.sock = None
            self.connected = False
            time.sleep(delay)
            delay = min(delay * 2, 60)


AUTO_VARS = ("T_fan", "H_fan", "T_hc", "H_hc")      # as the ESP32 names them (hc = cooling pad)
AUTO_OPS = ("<", "<=", ">", ">=")


def clean_auto(c):
    """The Auto settings, checked and rebuilt field by field.

    Only the fields the ESP32 knows are passed on, each inside a sensible
    range, so nothing odd typed in a browser can reach the board.
    Returns (settings, None) or (None, reason)."""
    def num(v, lo, hi, whole=False):
        try:
            x = float(v)
        except (TypeError, ValueError):
            raise ValueError("a number is missing or not a number")
        if x != x or x in (float("inf"), float("-inf")):
            raise ValueError("a number is not valid")
        x = max(lo, min(hi, x))
        if whole:
            return int(round(x))
        x = round(x, 3)
        return int(x) if x == int(x) else x

    def conds(block, name):
        if not isinstance(block, dict):
            raise ValueError(name + " conditions are missing")
        lst = block.get("c") or []
        if not isinstance(lst, list) or len(lst) > 6:
            raise ValueError(name + ": at most 6 conditions")
        out = []
        for x in lst:
            if not isinstance(x, dict):
                raise ValueError(name + ": a condition is not valid")
            a, op, b = x.get("a"), x.get("op"), x.get("b")
            if a not in AUTO_VARS or op not in AUTO_OPS or b not in AUTO_VARS + ("const",):
                raise ValueError(name + ": a condition uses an unknown value or comparison")
            out.append({"en": bool(x.get("en")), "a": a, "op": op, "b": b, "k": num(x.get("k", 0), -1000, 1000)})
        return {"logic": "or" if block.get("logic") == "or" else "and", "c": out}

    try:
        if not isinstance(c, dict):
            raise ValueError("settings are missing")
        steps = c.get("steps") or []
        if not isinstance(steps, list) or not 1 <= len(steps) <= 8:
            raise ValueError("fan stages: between 1 and 8")
        st = [{"en": bool(x.get("en")), "s": num(x.get("s", 0), 0, 100, True),
               "hold": num(x.get("hold", 1), 1, 600, True)} for x in steps if isinstance(x, dict)]
        if len(st) != len(steps) or not any(x["en"] for x in st):
            raise ValueError("at least one fan stage must be switched on")
        stall = c.get("stall") or {}
        out = {
            "auto_on": bool(c.get("auto_on")),
            "manual_timeout_min": num(c.get("manual_timeout_min", 10), 1, 1440, True),
            "cooldown_min": num(c.get("cooldown_min", 5), 0, 1440, True),
            "max_run_min": num(c.get("max_run_min", 0), 0, 1440, True),
            "stop_fan_off": bool(c.get("stop_fan_off")),
            "start": conds(c.get("start"), "Start"),
            "stop": conds(c.get("stop"), "Stop"),
            "stall": {"en": bool(stall.get("en")), "dt": num(stall.get("dt", 0.5), 0, 50),
                      "chg": num(stall.get("chg", 0.2), 0, 50), "n": num(stall.get("n", 3), 1, 100, True)},
            "steps": st,
        }
        return out, None
    except ValueError as e:
        return None, str(e)


class Device:
    """What the ESP32 last told us, for one room."""

    # command -> allowed values; 'needs' = what must be true before it is sent
    COMMANDS = {
        "manual":    {"values": ("ON", "OFF"),                 "needs": "online"},
        "keepalive": {"values": ("1",),                        "needs": "manual"},
        "pump":      {"values": ("ON", "OFF"),                 "needs": "manual"},
        "valve":     {"values": ("ON", "OFF"),                 "needs": "manual"},
        "fan":       {"values": ("ON", "OFF"),                 "needs": "manual"},
        # CHANGED 22/12/2026: the ESP32 takes any percentage, so the five values
        # below are only the presets the page offers; "range" is what is allowed.
        "fan_speed": {"values": ("0", "25", "50", "75", "100"),
                      "range": (0, 100), "needs": "manual"},
        "read":      {"values": ("1",),                        "needs": "manual"},
    }

    def __init__(self, room):
        self.room = room
        self.base = room["control"]["base"]
        self.lock = threading.Lock()
        self.status = None           # 'online' / 'offline' / None (not heard yet)
        self.status_at = None
        self.state = {}
        self.state_at = None
        self.deadline = None         # epoch seconds when manual mode times out
        self.data = {}
        self.data_at = None
        self.cfg, self.cfg_at, self.cfg_from = None, None, None
        self.ack, self.ack_at = None, None
        self.cfg_sent_at = None
        try:
            with open(AUTO_CACHE, encoding="utf-8") as fh:
                c = json.load(fh)
            if isinstance(c.get("cfg"), dict):
                self.cfg, self.cfg_at, self.cfg_from = c["cfg"], c.get("at"), "saved copy"
        except (OSError, ValueError):
            pass
        self.esp_to_key = {c["esp"]: c["key"] for c in room["channels"] if c.get("esp")}
        self.mqtt = Mqtt(MQTT_HOST, MQTT_PORT,
                         [self.base, self.base + "/state", self.base + "/status",
                          self.base + "/cfg", self.base + "/cfg/ack"],
                         self.on_message)

    def on_message(self, topic, payload):
        now = time.time()
        with self.lock:
            if topic == self.base + "/status":
                self.status = payload.strip().lower()
                self.status_at = now
            elif topic == self.base + "/state":
                st = parse_kv(payload)
                self.state, self.state_at = st, now
                left = st.get("manual_left_s")
                self.deadline = now + left if (st.get("mode") == "manual" and isinstance(left, float)) else None
            elif topic == self.base + "/cfg":
                try:
                    c = json.loads(payload)
                except ValueError:
                    c = None
                if isinstance(c, dict) and c.get("start") and c.get("stop") and c.get("steps"):
                    self.cfg, self.cfg_at, self.cfg_from = c, now, "esp32"
                    try:
                        with open(AUTO_CACHE, "w", encoding="utf-8") as fh:
                            json.dump({"cfg": c, "at": now}, fh)
                    except OSError:
                        pass
            elif topic == self.base + "/cfg/ack":
                self.ack, self.ack_at = payload.strip(), now
            elif topic == self.base:
                d = parse_kv(payload)
                self.data = {self.esp_to_key[k]: v for k, v in d.items() if k in self.esp_to_key}
                self.data_at = now

    def online(self):
        """Believe the ESP32's own status message; without one, judge by how recently it spoke."""
        now = time.time()
        heard = max([t for t in (self.state_at, self.data_at) if t] or [0])
        if self.status == "offline" and (not heard or heard <= (self.status_at or 0)):
            return False
        if self.status == "online":
            return True
        return bool(heard) and now - heard < ONLINE_GRACE

    def snapshot(self):
        now = time.time()
        with self.lock:
            st = dict(self.state)
            online = self.online()
            num = lambda k: int(st[k]) if isinstance(st.get(k), float) else None
            left = max(0, int(round(self.deadline - now))) if self.deadline else None
            return {
                "broker": {"connected": self.mqtt.connected, "host": MQTT_HOST,
                           "error": "" if self.mqtt.connected else self.mqtt.error},
                "online": online,
                "status_said": self.status,
                "mode": st.get("mode") if isinstance(st.get("mode"), str) else None,
                "manual_left_s": left if online else None,
                "pump": num("pump"), "valve": num("valve"), "fan": num("fan"),
                "fan_speed": num("fan_speed"), "float": num("float"),
                "state_age_s": round(now - self.state_at, 1) if self.state_at else None,
                "data_age_s": round(now - self.data_at, 1) if self.data_at else None,
                "data": dict(self.data),
            }

    def auto_snapshot(self):
        now = time.time()
        with self.lock:
            return {
                "cfg": self.cfg,
                "cfg_from": self.cfg_from,
                "cfg_age_s": round(now - self.cfg_at, 1) if self.cfg_at else None,
                "ack": self.ack,
                "ack_age_s": round(now - self.ack_at, 1) if self.ack_at else None,
                "sent_age_s": round(now - self.cfg_sent_at, 1) if self.cfg_sent_at else None,
                "online": self.online(),
                "connected": self.mqtt.connected,
            }

    def send_auto(self, cfg):
        clean, err = clean_auto(cfg)
        if err:
            return 400, err
        if not self.mqtt.connected:
            return 503, "the dashboard is not connected to the MQTT broker"
        if not self.online():
            return 409, "the ESP32 is offline"
        if not self.mqtt.publish(self.base + "/cfg/set", json.dumps(clean, separators=(",", ":"))):
            return 503, "could not send to the broker"
        with self.lock:
            self.cfg_sent_at = time.time()
        return 200, "sent"

    def send(self, cmd, value):
        spec = self.COMMANDS.get(cmd)
        if not spec:
            return 400, "unknown command"
        value = str(value).strip().upper() if cmd in ("manual", "pump", "valve", "fan") else str(value).strip()
        rng = spec.get("range")
        if rng:
            try:
                n = int(round(float(value)))
            except ValueError:
                return 400, cmd + " must be a number"
            if not rng[0] <= n <= rng[1]:
                return 400, "%s must be between %d and %d" % (cmd, rng[0], rng[1])
            value = str(n)
        elif value not in spec["values"]:
            return 400, "value not allowed for " + cmd
        snap = self.snapshot()
        if not snap["broker"]["connected"]:
            return 503, "the dashboard is not connected to the MQTT broker"
        if not snap["online"]:
            return 409, "the ESP32 is offline"
        if spec["needs"] == "manual" and snap["mode"] != "manual":
            return 409, "switch to Manual mode first"
        if not self.mqtt.publish(self.base + "/cmd/" + cmd, value):
            return 503, "could not send to the broker"
        return 200, "sent"


# ---- gas node: step timings -------------------------------------------------
# The Arduino Mega reads <topic>_set at the start of each round (the message is
# retained, so a node that is offline gets it when it reconnects), saves the
# values to EEPROM, and answers on <topic>_cfg with what it now holds.
# Besides the default set there are up to GAS_WINDOWS time windows, each with
# its own timings: wN=<from min>/<to min>/v1/v2/v3/p1/p2/p3/off/gap or wN=off.
# The node picks the set by its clock at the start of each round (act=0 is the
# default set, act=N window N).
GAS_KEYS = ("v1", "v2", "v3", "p1", "p2", "p3", "off", "gap")
GAS_LIMITS = {"v1": (5, 600), "v2": (5, 600), "v3": (5, 600),
              "p1": (0, 600), "p2": (0, 600), "p3": (0, 600),
              "off": (0, 600), "gap": (0, 86400)}          # the same limits as the sketch
# CHANGED 21/12/2026: gap was (0, 3600). The sketch now takes up to 24 h, and
# the one value above that range, 99999, means HOLD: finish the round, then
# wait with the fan and valves off until different timings arrive.
GAS_HOLD = 99999
GAS_VALVES = ("e1", "e2", "e3")   # 1 = that valve is used, 0 = skipped every round
GAS_CACHE = os.path.join(HERE, "gas_timings.json")        # last timings the node reported
GAS_ONLINE_GRACE = 900          # s of silence before the gas node counts as offline
                                # (it reports its sensors about every 5 min)
GAS_ROUND_KEYS = ("v1", "p1", "v2", "p2", "v3", "p3", "off", "gap")   # one round, in seconds
GAS_WINDOWS = 3
# the node's sensors and the field in its reading that tells each one's state
# (a number = OK; "No device" / "No data" = fault; "wait" = warming up)
def _num_or_none(v):
    """a reading the node sent as a number, or None when it sent a word like 'No device'"""
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


GAS_SENSORS = [("CO", "co"), ("Methane, laser", "ch4"), ("Methane, MiCS", "ch4_mics"),
               ("Oxygen", "o2"), ("Temperature / humidity", "temp"), ("Ethanol", "etoh"),
               ("Air flow", "flow"), ("CO\u2082", "co2"), ("VOC (SGX)", "voc_sgx"),
               ("Probe 1", "prb_v1"), ("Probe 2", "prb_v2"), ("Probe 3", "prb_v3")]


def gas_battery_points(hours):
    """[[unix_s, volts], ...] oldest first, for the last `hours`."""
    cut = time.time() - hours * 3600
    out = []
    try:
        with open(GAS_BATT_FILE, newline="", encoding="utf-8") as fh:
            for row in csv.reader(fh):
                if len(row) < 2 or row[0] == "ts":
                    continue
                try:
                    t, v = int(float(row[0])), float(row[1])
                except ValueError:
                    continue
                if t >= cut:
                    out.append([t, v])
    except OSError:
        pass
    out.sort()
    return out


def gas_battery_range(from_s, to_s):
    """Logged points inside the window, plus the last one before it so a row at
    the very start of a chart still has a value to hold."""
    before, inside = None, []
    try:
        with open(GAS_BATT_FILE, newline="", encoding="utf-8") as fh:
            for row in csv.reader(fh):
                if len(row) < 2 or row[0] == "ts":
                    continue
                try:
                    t, v = int(float(row[0])), float(row[1])
                except ValueError:
                    continue
                if t < from_s:
                    if before is None or t > before[0]:
                        before = [t, v]
                elif t <= to_s:
                    inside.append([t, v])
    except OSError:
        return []
    inside.sort()
    return ([before] if before else []) + inside


def fill_battery(rows, from_ms, to_ms):
    """Carry each logged voltage forward onto the rows that follow it, the way a
    meter reading stands until the next one is taken. Rows before the first
    logged point keep None, which charts simply skip."""
    if not rows:
        return
    pts = gas_battery_range(from_ms // 1000, to_ms // 1000 + 1)
    i, cur = 0, None
    for r in rows:
        t = r["t"] / 1000.0
        while i < len(pts) and pts[i][0] <= t:
            cur = pts[i][1]
            i += 1
        r["volt"] = cur


def gas_battery_trim():
    """Rewrite the log without the points older than GAS_BATT_KEEP."""
    keep = gas_battery_points(GAS_BATT_KEEP / 3600.0)
    tmp = GAS_BATT_FILE + ".tmp"
    try:
        with open(tmp, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["ts", "volt"])
            w.writerows(keep)
        os.replace(tmp, GAS_BATT_FILE)
    except OSError:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _gas_set(c, where):
    out = {}
    for k in GAS_KEYS:
        try:
            x = float(c.get(k))
        except (TypeError, ValueError):
            raise ValueError(where + k + " is missing or not a number")
        if x != x or x in (float("inf"), float("-inf")):
            raise ValueError(where + k + " is not valid")
        lo, hi = GAS_LIMITS[k]
        if k == "gap" and int(round(x)) == GAS_HOLD:
            out[k] = GAS_HOLD                       # hold until new timings arrive
            continue
        if not lo <= x <= hi:
            raise ValueError(f"{where}{k} must be between {lo} and {hi} s")
        out[k] = int(round(x))
    return out


def clean_gas(c):
    """Every timing present, a whole number of seconds, inside its limits;
    windows switched off or with a start, an end and their own timings."""
    if not isinstance(c, dict):
        return None, "timings are missing"
    try:
        out = _gas_set(c, "")
        ws = c.get("w") or []
        if not isinstance(ws, list) or len(ws) > GAS_WINDOWS:
            raise ValueError(f"at most {GAS_WINDOWS} time windows")
        clean_w = []
        for i in range(GAS_WINDOWS):
            w = ws[i] if i < len(ws) and isinstance(ws[i], dict) else {}
            if not w.get("en"):
                clean_w.append({"en": False})
                continue
            name = f"window {i + 1}: "
            try:
                fr, to = int(w.get("from")), int(w.get("to"))
            except (TypeError, ValueError):
                raise ValueError(name + "start and end times are needed")
            if not (0 <= fr <= 1440 and 0 <= to <= 1440) or fr == to:
                raise ValueError(name + "start and end must be different times of day")
            clean_w.append(dict({"en": True, "from": fr, "to": to}, **_gas_set(w, name)))
        for e in GAS_VALVES:
            out[e] = 1 if c.get(e, 1) else 0        # missing = on, as before
        if not any(out[e] for e in GAS_VALVES):
            raise ValueError("at least one valve has to stay switched on")
        out["w"] = clean_w
        return out, None
    except ValueError as e:
        return None, str(e)


def gas_payload(c):
    """the cleaned settings -> 'v1=30,...,gap=60,w1=360/720/...,w2=off,w3=off'"""
    parts = [f"{k}={c[k]}" for k in GAS_KEYS]
    parts += [f"{e}={c.get(e, 1)}" for e in GAS_VALVES]
    for i, w in enumerate(c.get("w") or []):
        if w.get("en"):
            parts.append(f"w{i + 1}=" + "/".join(str(x) for x in [w["from"], w["to"]] + [w[k] for k in GAS_KEYS]))
        else:
            parts.append(f"w{i + 1}=off")
    return ",".join(parts)


def gas_kv(payload):
    """'v1=30,...,w1=360/720/...,act=1' -> dict, or None if a default timing is missing.
    A node that sends no wN keys has no windows."""
    d = parse_kv(payload)
    try:
        out = {k: int(d[k]) for k in GAS_KEYS}
    except (KeyError, TypeError, ValueError):
        return None
    ws = []
    for i in range(GAS_WINDOWS):
        v = str(d.get(f"w{i + 1}") or "off")
        nums = v.split("/")
        if len(nums) == 2 + len(GAS_KEYS):
            try:
                n = [int(float(x)) for x in nums]
                ws.append(dict({"en": True, "from": n[0], "to": n[1]}, **dict(zip(GAS_KEYS, n[2:]))))
                continue
            except ValueError:
                pass
        ws.append({"en": False})
    for e in GAS_VALVES:
        try:
            out[e] = 1 if int(d[e]) else 0
        except (KeyError, TypeError, ValueError):
            out[e] = 1                              # a node without the feature uses all three
    out["w"] = ws
    if isinstance(d.get("act"), float):
        out["act"] = int(d["act"])
    return out


class GasDevice:
    """The gas node's step timings, and when it last sent a reading."""

    def __init__(self, room):
        self.room = room
        base = room["control"]["base"]
        self.t_data, self.t_set, self.t_cfg = base, base + "_set", base + "_cfg"
        # the node checks every sensor every 15 s and reports on _status; "check" on _cmd asks now
        self.t_status, self.t_cmd = base + "_status", base + "_cmd"
        self.status_at, self.check_sent_at = None, None
        self.lock = threading.Lock()
        self.cfg, self.cfg_at, self.cfg_from = None, None, None
        self.req, self.req_at, self.sent_at = None, None, None
        self.data_at, self.valve, self.round = None, None, None
        self.fields = {}             # every field of the latest reading, as the node sent it
        self.batt_at = 0.0           # when the battery voltage was last written to the log
        self.batt_n = 0              # rows written since the last tidy-up
        try:
            with open(GAS_CACHE, encoding="utf-8") as fh:
                c = json.load(fh)
            if isinstance(c.get("cfg"), dict):
                self.cfg, self.cfg_at, self.cfg_from = c["cfg"], c.get("at"), "saved copy"
        except (OSError, ValueError):
            pass
        topics = [self.t_data, self.t_cfg, self.t_set, self.t_status]
        self.shared = Mqtt(MQTT_HOST, MQTT_PORT, topics, self.on_message)
        self.shared.label = "shared"
        self.own = Mqtt(MQTT_HOST, MQTT_PORT, topics, self.on_message)
        self.own.label = "own"
        self.mqtt = MqttGroup([self.shared, self.own])
        self.apply_broker()

    def apply_broker(self):
        """Point the two connections at what the settings now say."""
        mode, host, port, user, password = gas_broker()
        self.mode = mode
        self.own.host, self.own.port = host or MQTT_HOST, port
        self.own.user, self.own.password = user, password
        self.shared.set_wanted(mode in ("shared", "both"))
        self.own.set_wanted(mode in ("own", "both") and bool(host))
        return mode

    def on_message(self, topic, payload):
        now = time.time()
        with self.lock:
            if topic == self.t_cfg:
                c = gas_kv(payload)
                if c:
                    self.cfg, self.cfg_at, self.cfg_from = c, now, "node"
                    try:
                        with open(GAS_CACHE, "w", encoding="utf-8") as fh:
                            json.dump({"cfg": c, "at": now}, fh)
                    except OSError:
                        pass
            elif topic == self.t_set:
                # our own message, or the retained one the broker hands over on connect
                c = gas_kv(payload)
                if c:
                    self.req = c
                    self.req_at = self.req_at or now
            elif topic == self.t_status:
                self.status_at = now
                self.fields = {k.strip(): v.strip() for k, v in
                               (x.split("=", 1) for x in payload.split(",") if "=" in x)}
                self.log_battery(now)
            elif topic == self.t_data:
                self.data_at = now
                m = re.search(r"valve=(\d+)", payload)
                self.valve = int(m.group(1)) if m else self.valve
                m = re.search(r"round=(\d+)", payload)
                self.round = int(m.group(1)) if m else self.round
                body = payload.split("=>", 1)[-1]
                self.fields = {k.strip(): v.strip() for k, v in
                               (x.split("=", 1) for x in body.split(",") if "=" in x)}

    def online(self):
        """Alive if the node has spoken lately on either of its two topics: the sensor
        status it repeats every few minutes, or a reading while a valve is open. A retained
        _cfg does not count, as the broker replays that on every reconnect, even from a
        dead node.

        The sensor status is the one to trust, because it keeps coming whatever the
        timings are. Once a node has sent one, its silence is what decides, so the wait
        between rounds can be as long as you like without the node looking dead."""
        now = time.time()
        fresh = lambda t: bool(t) and now - t < GAS_ONLINE_GRACE
        if fresh(self.status_at) or fresh(self.data_at):
            return True
        if self.status_at:
            return False                      # it has the sensor checker: silence means gone
        # an older node that only sends readings: allow one whole round between them
        return bool(self.data_at) and now - self.data_at < self.quiet_ok()

    def quiet_ok(self):
        """How long a gap between readings is normal: one whole round by the node's own
        timings, plus a margin, so the wait between rounds is not read as a dead node."""
        sets = [self.cfg or {}]
        sets += [w for w in (self.cfg or {}).get("w") or [] if isinstance(w, dict) and w.get("en")]
        longest = 0.0
        for c in sets:
            try:
                longest = max(longest, sum(float(c.get(k) or 0) for k in GAS_ROUND_KEYS))
            except (TypeError, ValueError):
                pass
        return max(GAS_ONLINE_GRACE, longest + 300)

    def snapshot(self):
        now = time.time()
        age = lambda t: round(now - t, 1) if t else None
        with self.lock:
            return {
                "kind": "gas",
                "broker": {"connected": self.mqtt.connected,
                           "mode": self.mode,
                           "host": ", ".join("%s:%d" % (c.host, c.port)
                                             for c in self.mqtt.live) or "-",
                           "error": "" if self.mqtt.connected else self.mqtt.error},
                "online": self.online(),
                "data_age_s": age(self.data_at),
                "last_valve": self.valve, "last_round": self.round,
                "cfg": self.cfg, "cfg_from": self.cfg_from, "cfg_age_s": age(self.cfg_at),
                "requested": self.req, "sent_age_s": age(self.sent_at),
                "topics": {"set": self.t_set, "cfg": self.t_cfg, "data": self.t_data},
                "limits": {k: list(v) for k, v in GAS_LIMITS.items()},
                "windows": GAS_WINDOWS,
                "sensors": self.sensor_states(),
                # ADDED 22/12/2026: the MAX471 battery voltage. sensorStatusText() in
                # the sketch sends each sensor's FIRST field, and PwrMon's first field
                # is volt, so this arrives with every status message - no change to
                # Node-RED or the CSV is needed for the page to show a battery level.
                "batt_v": _num_or_none(self.fields.get("volt")),
                "status_age_s": age(self.status_at), "check_sent_age_s": age(self.check_sent_at),
            }

    def log_battery(self, now):
        """Append the battery voltage, at most one point every GAS_BATT_EVERY
        seconds (call with the lock held). A node with no MAX471, or one that
        reported a word instead of a number, writes nothing."""
        v = _num_or_none(self.fields.get("volt"))
        if v is None or now - self.batt_at < GAS_BATT_EVERY:
            return
        self.batt_at = now
        try:
            new = not os.path.exists(GAS_BATT_FILE)
            with open(GAS_BATT_FILE, "a", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                if new:
                    w.writerow(["ts", "volt"])
                w.writerow([int(now), round(v, 3)])
        except OSError:
            return                      # a full or read-only disk must not stop the node
        self.batt_n += 1
        if self.batt_n >= GAS_BATT_TRIM:
            self.batt_n = 0
            gas_battery_trim()

    def sensor_states(self):
        """Each sensor's state in the latest reading (call with the lock held)."""
        out = []
        for name, key in GAS_SENSORS:
            v = self.fields.get(key)
            if v is None:
                st = "unknown"
            else:
                try:
                    float(v)
                    st = "ok"
                except ValueError:
                    st = "wait" if v.lower() == "wait" else "fault"
            out.append({"name": name, "key": key, "state": st, "value": v})
        return out

    def send_check(self):
        """Ask the node to send each sensor's state now (it answers within about 15 s,
        or once the open valve closes)."""
        if not self.mqtt.connected:
            return 503, "the dashboard is not connected to the MQTT broker"
        with self.lock:
            if self.check_sent_at and time.time() - self.check_sent_at < 5:
                return 200, "sent"
        if not self.mqtt.publish(self.t_cmd, "check"):
            return 503, "could not send to the broker"
        with self.lock:
            self.check_sent_at = time.time()
        return 200, "sent"

    def send_timings(self, cfg):
        clean, err = clean_gas(cfg)
        if err:
            return 400, err
        if not self.mqtt.connected:
            return 503, "the dashboard is not connected to the MQTT broker"
        # retained, so a node that is offline now still gets it when it reconnects
        payload = gas_payload(clean)
        if not self.mqtt.publish(self.t_set, payload, retain=True):
            return 503, "could not send to the broker"
        with self.lock:
            self.req, self.req_at, self.sent_at = clean, time.time(), time.time()
        return 200, "sent"

    # the cool room's endpoints do not apply to the gas node
    def send(self, cmd, value):
        return 400, "this room has no manual commands"

    def send_auto(self, cfg):
        return 400, "this room has no Auto settings"

    def auto_snapshot(self):
        return {"cfg": None, "available": False}


DEVICES = {}           # room id -> Device or GasDevice


class Guard:
    """Control password, unlock tokens, and limits on guessing.

    Per address: 5 wrong passwords -> locked out for 15 minutes.
    Everyone together: 20 wrong passwords in an hour -> unlocking is
    switched off for an hour. A short password survives far longer this way."""

    def __init__(self):
        self.lock = threading.Lock()
        self.tokens = {}            # token -> expiry
        self.fails = {}             # ip -> [timestamps]
        self.all_fails = []
        self.global_until = 0

    @staticmethod
    def stored():
        try:
            with open(CONTROL_FILE, encoding="utf-8") as fh:
                d = json.load(fh)
            return d if d.get("hash") and d.get("salt") else None
        except (OSError, ValueError):
            return None

    @staticmethod
    def make(password):
        salt = secrets.token_bytes(16)
        it = 200_000
        h = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, it)
        return {"algo": "pbkdf2-sha256", "iter": it, "salt": salt.hex(), "hash": h.hex()}

    def check(self, password):
        d = self.stored()
        if not d:
            return False
        h = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                                bytes.fromhex(d["salt"]), int(d["iter"]))
        return hmac.compare_digest(h.hex(), d["hash"])

    def unlock(self, ip, password):
        now = time.time()
        with self.lock:
            if now < self.global_until:
                return 429, "too many wrong passwords recently — try again in %d min" % \
                    (int((self.global_until - now) / 60) + 1), None
            mine = [t for t in self.fails.get(ip, []) if now - t < 900]
            self.fails[ip] = mine
            if len(mine) >= 5:
                return 429, "too many wrong passwords — try again in %d min" % \
                    (int((900 - (now - mine[0])) / 60) + 1), None
        if not self.stored():
            return 503, "no control password is set on the server", None
        ok = self.check(password or "")
        with self.lock:
            if not ok:
                self.fails.setdefault(ip, []).append(now)
                self.all_fails = [t for t in self.all_fails if now - t < 3600] + [now]
                if len(self.all_fails) >= 20:
                    self.global_until = now + 3600
                left = 5 - len(self.fails[ip])
                return 401, "wrong password" + (" (%d tries left)" % left if left > 0 else ""), None
            self.fails.pop(ip, None)
            tok = secrets.token_urlsafe(24)
            self.tokens = {t: e for t, e in self.tokens.items() if e > now}
            self.tokens[tok] = now + TOKEN_TTL
            return 200, "unlocked", tok

    def valid(self, token):
        now = time.time()
        with self.lock:
            exp = self.tokens.get(token or "")
            if not exp or exp < now:
                self.tokens.pop(token or "", None)
                return False
            self.tokens[token] = now + TOKEN_TTL       # sliding: active use keeps it open
            return True

    def drop(self, token):
        with self.lock:
            self.tokens.pop(token or "", None)


GUARD = Guard()


# ---------------------------------------------------------------- web sign-in
# CHANGED 23/12/2026: COOLROOM_LOGIN lets a second service on another port keep
# its own sign-in, so one program folder can serve two sites with separate users.
WEB_LOGIN_FILE = os.environ.get("COOLROOM_LOGIN", os.path.join(HERE, "web_login.json"))
# CHANGED 23/12/2026: COOLROOM_SESSIONS moves just the session file, so a second
# service can share this data folder - and so see the solar and corntrol feeds in
# it - while keeping its own signed-in users.
WEB_SESS_FILE  = os.environ.get("COOLROOM_SESSIONS",
                                os.path.join(FEED_DIR, "web_sessions.json"))
WEB_COOKIE     = "crs"
WEB_TTL_SHORT  = 12 * 3600          # "keep me signed in" off
WEB_TTL_LONG   = 30 * 86400         # "keep me signed in" on


class WebAuth:
    """Dashboard sign-in checked here on the server, so the data under /api/
    is only served to someone who has signed in. The session id travels in an
    HttpOnly cookie the page's scripts cannot read; only its hash is stored.

    web_login.json is {"user": "...", "algo": "pbkdf2-sha256", "iter", "salt",
    "hash"} (set with --set-web-login) or the older {"user", "algo": "sha256-v1",
    "hash"}. Per address: 5 wrong tries -> 15 min wait; 30 wrong tries from
    everyone in an hour -> sign-in off for an hour."""

    def __init__(self):
        self.lock = threading.Lock()
        self.sess = {}
        self.fails = {}
        self.all_fails = []
        self.global_until = 0
        try:
            with open(WEB_SESS_FILE, encoding="utf-8") as fh:
                d = json.load(fh)
            now = time.time()
            self.sess = {k: v for k, v in d.items() if isinstance(v, dict) and v.get("exp", 0) > now}
        except (OSError, ValueError):
            pass

    @staticmethod
    def stored():
        try:
            with open(WEB_LOGIN_FILE, encoding="utf-8") as fh:
                d = json.load(fh)
            return d if d.get("user") and d.get("hash") else None
        except (OSError, ValueError):
            return None

    @staticmethod
    def _key(tok):
        return hashlib.sha256(("crs|" + tok).encode("utf-8")).hexdigest()

    def _save(self):
        try:
            tmp = WEB_SESS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self.sess, fh)
            os.chmod(tmp, 0o600)
            os.replace(tmp, WEB_SESS_FILE)
        except OSError as e:
            sys.stderr.write(f"web sessions not saved: {e!r}\n")

    def check(self, user, password):
        d = self.stored()
        if not d or not user or not password:
            return None
        u = str(user).strip().lower()
        if u != str(d["user"]).strip().lower():
            return None
        if d.get("algo") == "sha256-v1":
            h = hashlib.sha256(("coolroom-v1|" + u + "|" + password).encode("utf-8")).hexdigest()
        else:
            h = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                                    bytes.fromhex(d["salt"]), int(d["iter"])).hex()
        return d["user"] if hmac.compare_digest(h, d["hash"]) else None

    def login(self, ip, user, password, remember):
        now = time.time()
        with self.lock:
            if now < self.global_until:
                return 429, "too many wrong sign-ins recently — try again in %d min" % \
                    (int((self.global_until - now) / 60) + 1), None
            mine = [t for t in self.fails.get(ip, []) if now - t < 900]
            self.fails[ip] = mine
            if len(mine) >= 5:
                return 429, "too many wrong tries — try again in %d min" % \
                    (int((900 - (now - mine[0])) / 60) + 1), None
        if not self.stored():
            return 503, "no dashboard sign-in is set on the server", None
        name = self.check(user, password)
        with self.lock:
            if not name:
                self.fails.setdefault(ip, []).append(now)
                self.all_fails = [t for t in self.all_fails if now - t < 3600] + [now]
                if len(self.all_fails) >= 30:
                    self.global_until = now + 3600
                return 401, "That username and password don't match.", None
            self.fails.pop(ip, None)
            tok = secrets.token_urlsafe(32)
            ttl = WEB_TTL_LONG if remember else WEB_TTL_SHORT
            self.sess = {k: v for k, v in self.sess.items() if v.get("exp", 0) > now}
            self.sess[self._key(tok)] = {"u": name, "exp": now + ttl, "rem": bool(remember)}
            self._save()
            return 200, "signed in", {"tok": tok, "u": name, "exp": now + ttl, "rem": bool(remember), "ttl": ttl}

    def session(self, tok):
        if not tok:
            return None
        with self.lock:
            v = self.sess.get(self._key(tok))
            if not v or v.get("exp", 0) < time.time():
                return None
            return v

    def logout(self, tok):
        with self.lock:
            if self.sess.pop(self._key(tok or ""), None) is not None:
                self._save()

    def logout_all(self):
        with self.lock:
            self.sess = {}
            self._save()


WEB = WebAuth()


# ========================================================================
# DAILY EMAIL — the server writes a plain summary of the day and sends it
# by e-mail, so the numbers reach you (and anything reading your inbox)
# without opening the dashboard.
#
# Two files, on purpose:
#   mail.json       what to send and when. Edited from the Settings page.
#   mail_cred.json  the account that sends it. Typed in the terminal with
#                   --set-mail, kept at mode 600, never shown by the API
#                   and never in the repository.
# ========================================================================
MAIL_FILE = os.path.join(FEED_DIR, "mail.json")   # data/ is the only folder the service may write
MAIL_CRED_FILE = os.path.join(HERE, "mail_cred.json")   # written by --set-mail, only read by the service
MAIL_DEFAULTS = {"enabled": False, "to": "", "hour": 19, "minute": 0, "rooms": [],
                 "span": "yesterday",      # "yesterday" = a whole day, midnight to midnight
                 "attach": True,           # the readings themselves, as a CSV file
                 "last_sent": "", "last_error": "", "last_ok": ""}


def mail_settings():
    d = dict(MAIL_DEFAULTS)
    try:
        with open(MAIL_FILE, encoding="utf-8") as fh:
            got = json.load(fh)
        if isinstance(got, dict):
            d.update({k: v for k, v in got.items() if k in MAIL_DEFAULTS})
    except (OSError, ValueError):
        pass
    try:
        d["hour"] = max(0, min(23, int(d["hour"])))
        d["minute"] = max(0, min(59, int(d["minute"])))
    except (TypeError, ValueError):
        d["hour"], d["minute"] = 19, 0
    d["rooms"] = [r for r in (d["rooms"] or []) if r in BY_ID]
    if d["span"] not in ("yesterday", "today"):
        d["span"] = "yesterday"
    d["attach"] = bool(d["attach"])
    return d


def mail_day(st, now=None):
    """Which day the next message is about."""
    now = now or datetime.now(TZ)
    if st["span"] == "yesterday":
        return (now.date() - timedelta(days=1)).isoformat()
    return now.strftime("%Y-%m-%d")


def mail_save(d):
    try:
        os.makedirs(os.path.dirname(MAIL_FILE), exist_ok=True)
        tmp = MAIL_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, indent=1)
        os.replace(tmp, MAIL_FILE)
    except OSError as e:
        raise RuntimeError(f"cannot write {MAIL_FILE} ({e.strerror}). The service is only "
                           f"allowed to write inside its data folder.") from e


def mail_cred():
    try:
        with open(MAIL_CRED_FILE, encoding="utf-8") as fh:
            c = json.load(fh)
        return c if c.get("host") and c.get("user") else None
    except (OSError, ValueError):
        return None


def mail_addresses(to):
    """Split the Settings box into addresses, keeping only ones that look real."""
    out = []
    for part in re.split(r"[,;\s]+", str(to or "")):
        part = part.strip()
        if part and re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", part):
            out.append(part)
    return out


def day_span_ms(day):
    """Midnight to midnight of one day, in milliseconds."""
    d0 = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=TZ)
    lo = int(d0.timestamp() * 1000)
    return lo, lo + 86400000 - 1


def day_csv(day, room):
    """Every reading of one day as a CSV file, with the names used on the dashboard."""
    lo, hi = day_span_ms(day)
    rows, _ = readings(room, lo, hi, 1000000)
    buf = io.StringIO()
    w = csv.writer(buf)
    chans = room["channels"]
    w.writerow(["Date", "Time"] + [c["label"] + (" (" + c["unit"] + ")" if c.get("unit") else "")
                                   for c in chans])
    for r in rows:
        t = datetime.fromtimestamp(r["t"] / 1000, TZ)
        w.writerow([t.strftime("%Y-%m-%d"), t.strftime("%H:%M:%S")] +
                   [("" if r.get(c["key"]) is None else r.get(c["key"])) for c in chans])
    return buf.getvalue(), len(rows)


def day_report(day, room_ids):
    """A plain-text account of one day, room by room, channel by channel."""
    lo, hi = day_span_ms(day)
    lines = ["Cool Room Monitor", "Day: " + day + "  (00:00 to 24:00)", ""]
    for rid in room_ids:
        room = BY_ID.get(rid)
        if not room:
            continue
        rows, total = readings(room, lo, hi, 100000)
        lines.append("=" * 58)
        lines.append(f"{room['name']}  ({total} readings)")
        lines.append("=" * 58)
        if not rows:
            lines += ["  no readings on this day", ""]
            continue
        hhmm = lambda ms: datetime.fromtimestamp(ms / 1000, TZ).strftime("%H:%M")
        first, last = hhmm(rows[0]["t"]), hhmm(rows[-1]["t"])
        span = (rows[-1]["t"] - rows[0]["t"]) / 1000.0
        cover = min(100.0, span / 864.0)        # share of 24 h, as a percentage
        lines.append(f"  first {first}, last {last}, covering about {cover:.0f}% of the day")
        lines.append("")
        lines.append(f"  {'channel':34s}{'min':>10s}{'average':>10s}{'max':>10s}{'last':>10s}  readings")
        for c in room["channels"]:
            if c.get("state"):
                continue
            vals = [r[c["key"]] for r in rows if isinstance(r.get(c["key"]), (int, float))]
            if not vals:
                continue
            dec = int(c.get("dec", 1))
            unit = (" " + c["unit"]) if c.get("unit") else ""
            name = (c["label"] + unit)[:34]
            lines.append(f"  {name:34s}{min(vals):10.{dec}f}{sum(vals)/len(vals):10.{dec}f}"
                         f"{max(vals):10.{dec}f}{vals[-1]:10.{dec}f}  {len(vals)}")
        gaps = []
        for a, b in zip(rows, rows[1:]):
            mins = (b["t"] - a["t"]) / 60000.0
            if mins >= 15:
                gaps.append(f"{hhmm(a['t'])}-{hhmm(b['t'])} ({mins:.0f} min)")
        if gaps:
            lines.append("")
            lines.append("  quiet spells over 15 min: " + ", ".join(gaps[:8])
                         + (" ..." if len(gaps) > 8 else ""))
        lines.append("")
    lines.append("Sent by the dashboard on " + datetime.now(TZ).strftime("%Y-%m-%d %H:%M"))
    return "Cool Room Monitor - " + day, "\n".join(lines)


def mail_send(to_list, subject, body, files=None):
    """Hand the message to the mail account set with --set-mail."""
    c = mail_cred()
    if not c:
        raise RuntimeError("no mail account on the server yet "
                           "(run: python3 coolroom_api.py --set-mail)")
    if not to_list:
        raise RuntimeError("no address to send to")
    msg = EmailMessage()
    msg["From"] = c.get("sender") or c["user"]
    msg["To"] = ", ".join(to_list)
    msg["Subject"] = subject
    msg.set_content(body)
    for name, text in (files or []):
        msg.add_attachment(("\ufeff" + text).encode("utf-8"),      # BOM, so Excel reads Thai
                           maintype="text", subtype="csv", filename=name)
    port = int(c.get("port") or 587)
    if port == 465:
        with smtplib.SMTP_SSL(c["host"], port, timeout=30) as sm:
            sm.login(c["user"], c["password"])
            sm.send_message(msg)
    else:
        with smtplib.SMTP(c["host"], port, timeout=30) as sm:
            sm.ehlo()
            if c.get("tls", True):
                sm.starttls()                      # Gmail and most others require this
                sm.ehlo()
            if c.get("password"):
                sm.login(c["user"], c["password"])
            sm.send_message(msg)


def mail_send_day(day, settings=None, prefix=""):
    st = settings or mail_settings()
    rooms = st["rooms"] or [r["id"] for r in ROOMS
                            if not r.get("hidden") and os.path.isdir(r["dir"])]
    subject, body = day_report(day, rooms)
    files = []
    if st["attach"]:
        for rid in rooms:
            room = BY_ID.get(rid)
            if not room:
                continue
            text, n = day_csv(day, room)
            if n:
                files.append((f"{rid}_{day}.csv", text))
        body += "\n\nAttached: " + (", ".join(f for f, _ in files) if files
                                     else "nothing, there were no readings")
    mail_send(mail_addresses(st["to"]), prefix + subject, body, files)
    return subject


def mail_loop():
    """Once a day, a little after the chosen time, send that day's summary."""
    while True:
        time.sleep(30)
        try:
            st = mail_settings()
            if not st["enabled"] or not mail_addresses(st["to"]) or not mail_cred():
                continue
            now = datetime.now(TZ)
            day = mail_day(st, now)
            due = now.hour * 60 + now.minute >= st["hour"] * 60 + st["minute"]
            if not due or st["last_sent"] == day:
                continue
            st["last_sent"] = day                   # marked first, so one failure
            try:                                    # cannot start a retry loop
                mail_send_day(day, st)
                st["last_ok"] = datetime.now(TZ).strftime("%Y-%m-%d %H:%M")
                st["last_error"] = ""
                print(f"daily mail sent for {day}", flush=True)
            except Exception as e:
                st["last_error"] = f"{datetime.now(TZ).strftime('%Y-%m-%d %H:%M')}: {e}"
                sys.stderr.write(f"daily mail failed: {e!r}\n")
            mail_save(st)
        except Exception as e:                      # never let the thread die
            sys.stderr.write(f"mail loop: {e!r}\n")


def set_mail_cli():
    print("Set the account the dashboard sends its daily summary from.")
    print("For Gmail: host smtp.gmail.com, port 587, and an app password")
    print("(Google Account > Security > 2-Step Verification > App passwords),")
    print("not your normal Gmail password.")
    host = input("SMTP host [smtp.gmail.com]: ").strip() or "smtp.gmail.com"
    port = input("Port [587]: ").strip() or "587"
    user = input("Username (the full e-mail address): ").strip()
    if not user:
        print("Empty username - nothing changed.")
        return 1
    pw = getpass.getpass("App password: ")
    if not pw:
        print("Empty password - nothing changed.")
        return 1
    sender = input(f"Send as [{user}]: ").strip() or user
    with open(MAIL_CRED_FILE, "w", encoding="utf-8") as fh:
        json.dump({"host": host, "port": int(port), "user": user,
                   "password": pw, "sender": sender, "tls": int(port) != 465}, fh)
    os.chmod(MAIL_CRED_FILE, 0o600)
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        st = os.stat(HERE)
        os.chown(MAIL_CRED_FILE, st.st_uid, st.st_gid)
    print("Saved to", MAIL_CRED_FILE)
    print("Now restart the service:  sudo systemctl restart coolroom")
    print("Then turn the daily e-mail on under Settings on the dashboard.")
    return 0


def control_log(ip, room, cmd, value, result):
    line = "%s  %-15s  %s  %s=%s  %s\n" % (
        datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S"), ip, room, cmd, value, result)
    sys.stderr.write("control: " + line)
    try:
        with open(CONTROL_LOG, "a", encoding="utf-8") as fh:
            fh.write(line)
    except OSError:
        pass


def set_password_cli():
    print("Set the control password for the dashboard (pump, valve, fan).")
    p1 = getpass.getpass("New control password: ")
    p2 = getpass.getpass("Type it again: ")
    if not p1:
        print("Empty password — nothing changed."); return 1
    if p1 != p2:
        print("The two entries differ — nothing changed."); return 1
    with open(CONTROL_FILE, "w", encoding="utf-8") as fh:
        json.dump(Guard.make(p1), fh)
    os.chmod(CONTROL_FILE, 0o600)
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        # run with sudo: hand the file to whoever owns this folder (the service user)
        st = os.stat(HERE)
        os.chown(CONTROL_FILE, st.st_uid, st.st_gid)
    print("Saved to", CONTROL_FILE, "— restart the service to be sure it is used:")
    print("  sudo systemctl restart coolroom")
    return 0


# ==========================================================================
# FEEDS — Deye solar and the CORNTROL cold room, logged to daily CSV files
# ==========================================================================
def _feed_cell(v, state=False):
    """One JSON value as a CSV cell: booleans 1/0, null empty, text only for on/off."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, (int, float)):
        return "" if v != v else repr(float(v)) if isinstance(v, float) else str(v)
    s = str(v).strip()
    try:
        float(s)
        return s
    except ValueError:
        pass
    if state:
        return "0" if s.lower() in ("", "0", "false", "off", "no", "none", "ok", "normal") else "1"
    return ""


def _parse_ts(ts):
    try:
        d = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=TZ)
    except (ValueError, TypeError):
        return None


class FeedLogger:
    """Subscribes to the JSON feeds and appends one row per new message.

    Both topics are retained, so every reconnect hands back the last message
    again; a row is written only when its 'ts' differs from the last one."""

    def __init__(self, rooms):
        self.rooms = {r["feed"]["topic"]: r for r in rooms}
        self.last = {}
        self.same = {}     # topic -> (values, first time they were seen)
        self.rows = {}
        self.lock = threading.Lock()
        self.mqtt = Mqtt(MQTT_HOST, MQTT_PORT, list(self.rooms), self.on_message)

    def _prime(self, room):
        days = list_days(room)
        if not days:
            return
        path = files_for(room)[days[-1]][-1]
        try:
            with open(path, newline="", encoding="utf-8-sig", errors="replace") as fh:
                rows = list(csv.reader(fh))
            if len(rows) > 1 and rows[0] and rows[0][-1] == "ts":
                self.last[room["feed"]["topic"]] = rows[-1][-1]
        except OSError:
            pass

    def start(self):
        for r in self.rooms.values():
            os.makedirs(r["dir"], exist_ok=True)
            self._prime(r)
        self.mqtt.start()

    def on_message(self, topic, payload):
        room = self.rooms.get(topic)
        if not room:
            return
        try:
            d = json.loads(payload)
        except ValueError:
            return
        if not isinstance(d, dict):
            return
        when = _parse_ts(d.get("ts")) or datetime.now(TZ)
        # Deye says when the inverter last reported: while it is offline the
        # cloud keeps returning that same reading, so it is saved only once
        dev = d.get("deviceTime") or d.get("lastUpdateTime")
        key = f"dev:{dev}" if dev else str(d.get("ts") or when.isoformat())
        local = when.astimezone(TZ)
        day = local.strftime("%Y-%m-%d")
        cols = [c["col"] for c in room["channels"]]
        row = [day, local.strftime("%H:%M:%S")] + \
              [_feed_cell(d.get(c["col"]), c.get("state")) for c in room["channels"]] + [key]
        path = os.path.join(room["dir"], f"{room['feed']['prefix']}_{day}.csv")
        vals = tuple(row[2:-1])
        if room["id"] == "solar" and _solar_dead(d):
            return
        with self.lock:
            if self.last.get(topic) == key:
                return
            # CORNTROL keeps sending its last values while the device is
            # offline. Identical readings for more than FROZEN_S are not new
            # readings: stop saving until something changes.
            prev = self.same.get(topic)
            now_s = time.time()
            if prev and prev[0] == vals:
                if now_s - prev[1] > FROZEN_S:
                    return
            else:
                self.same[topic] = (vals, now_s)
            self.last[topic] = key
            new = not os.path.exists(path)
            with open(path, "a", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                if new:
                    w.writerow(["date", "time"] + cols + ["ts"])
                w.writerow(row)
            self.rows[topic] = self.rows.get(topic, 0) + 1

    def status(self):
        return {"connected": self.mqtt.connected, "error": self.mqtt.error,
                "rows_written": dict(self.rows)}


FEEDS = None
FROZEN_S = 300


# ==========================================================================
# POWER — energy per source over a period, from the logged power readings
# ==========================================================================
# gap: the longest silence (s) still bridged; a longer gap counts as no data,
# never as zero, so a feed that stops does not invent or lose energy
POWER_SOURCES = [
    {"id": "solar_gen",  "label": "Solar generation",       "room": "solar",    "key": "generationPower",  "kind": "gen",  "gap": 900},
    {"id": "plant_load", "label": "Plant load (Deye)",      "room": "solar",    "key": "consumptionPower", "kind": "use",  "gap": 900},
    # Deye's wirePower is the power drawn from the grid (it equals the load at
    # night); purchasePower is used when the plant reports it, else wirePower
    {"id": "grid_buy",   "label": "Bought from grid",       "room": "solar",    "key": "_gridBuy",         "kind": "grid", "gap": 900},
    {"id": "batt_chg",   "label": "Battery charge",         "room": "solar",    "key": "chargePower",      "kind": "batt", "gap": 900},
    {"id": "batt_dis",   "label": "Battery discharge",      "room": "solar",    "key": "dischargePower",   "kind": "batt", "gap": 900},
    {"id": "corntrol",   "label": "Cold room (CORNTROL)",   "room": "corntrol", "key": "power",            "kind": "use",  "gap": 300},
    {"id": "coolroom",   "label": "Cool room (energy meter)", "room": "coolroom", "key": "watt",           "kind": "use",  "gap": 300},
]


def _rows_between(room, frm, to):
    out = []
    for day in days_between(room, frm, to):
        for r in load_day(room, day):
            if frm <= r["t"] <= to:
                out.append(r)
    out.sort(key=lambda r: r["t"])
    return out


def _day_of(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).strftime("%Y-%m-%d")


SOLAR_ON_W = 50        # the plant counts as producing above this


def solar_windows(rows, gap_s=900):
    """Spans of time when the solar plant was producing, merged."""
    pts = [(r["t"], r["generationPower"]) for r in rows if r.get("generationPower") is not None]
    out = []
    for (t1, v1), (t2, v2) in zip(pts, pts[1:]):
        if 0 < (t2 - t1) / 1000 <= gap_s and v1 >= SOLAR_ON_W and v2 >= SOLAR_ON_W:
            if out and out[-1][1] >= t1:
                out[-1][1] = t2
            else:
                out.append([t1, t2])
    return out


def window_test(wins):
    starts = [w[0] for w in wins]
    import bisect
    def inside(t):
        i = bisect.bisect_right(starts, t) - 1
        return i >= 0 and t <= wins[i][1]
    return inside


def integrate(rows, key, gap_s, keep=None):
    """Trapezoid energy. -> (Wh, seconds covered, peak W, n points, {day: [Wh, s]})
    keep(t): when given, only stretches whose middle passes count."""
    pts = [(r["t"], max(0.0, r[key])) for r in rows if r.get(key) is not None]
    if keep:
        pts = [p for p in pts if keep(p[0])]
    wh, cov, per = 0.0, 0.0, {}
    for (t1, v1), (t2, v2) in zip(pts, pts[1:]):
        dt = (t2 - t1) / 1000
        if dt <= 0 or dt > gap_s or (keep and not keep((t1 + t2) / 2)):
            continue
        e = (v1 + v2) / 2 * dt / 3600
        wh += e
        cov += dt
        d = per.setdefault(_day_of(t1), [0.0, 0.0])
        d[0] += e
        d[1] += dt
    peak = max((v for _, v in pts), default=None)
    return wh, cov, peak, len(pts), per


def on_share(rows, key, gap_s, keep=None):
    """Fraction of covered time a 0/1 channel was on."""
    pts = [(r["t"], r[key]) for r in rows if r.get(key) is not None and (not keep or keep(r["t"]))]
    on = tot = 0.0
    for (t1, v1), (t2, _) in zip(pts, pts[1:]):
        dt = (t2 - t1) / 1000
        if 0 < dt <= gap_s:
            tot += dt
            if v1:
                on += dt
    return (on / tot) if tot else None


def _solar_dead(r):
    """Deye now and then returns a frame with everything at 0 while the site
    is clearly running (load is never really 0): not a reading."""
    return all((r.get(k) in (None, 0)) for k in ("generationPower", "consumptionPower", "wirePower", "purchasePower"))


def _solar_clean(rows):
    out = []
    for r in rows:
        if _solar_dead(r):
            continue
        buy = r.get("purchasePower")
        r = dict(r, _gridBuy=buy if buy is not None else r.get("wirePower"))
        out.append(r)
    return out


def power_summary(frm, to, solar_only=False):
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    to = min(to, now)
    if to <= frm:
        to = frm + 1
    span = (to - frm) / 1000
    rows = {rid: _rows_between(BY_ID[rid], frm, to) for rid in ("solar", "corntrol", "coolroom")
            if rid in BY_ID and os.path.isdir(BY_ID[rid]["dir"])}
    if "solar" in rows:
        rows["solar"] = _solar_clean(rows["solar"])
    keep, wins = None, None
    if solar_only:
        wins = solar_windows(rows.get("solar", []))
        keep = window_test(wins)
        # coverage is measured against the producing hours, not the whole period
        span = sum(min(b, to) - max(a, frm) for a, b in wins if b > frm and a < to) / 1000 or 1

    # every local day the period touches, each clipped to the period
    days, cur = [], datetime.fromtimestamp(frm / 1000, TZ).date()
    last = datetime.fromtimestamp((to - 1) / 1000, TZ).date()
    while cur <= last and len(days) < 400:
        d0 = int(datetime(cur.year, cur.month, cur.day, tzinfo=TZ).timestamp() * 1000)
        d1 = d0 + 86400_000
        days.append({"day": cur.isoformat(), "span_s": (min(d1, to) - max(d0, frm)) / 1000, "kwh": {}, "cover": {}})
        cur += timedelta(days=1)
    by_day = {d["day"]: d for d in days}

    sources = []
    for src in POWER_SOURCES:
        rr = rows.get(src["room"])
        if rr is None:
            continue
        wh, cov, peak, n, per = integrate(rr, src["key"], src["gap"], keep)
        out = {k: src[k] for k in ("id", "label", "room", "key", "kind")}
        out.update({"kwh": round(wh / 1000, 3), "points": n,
                    "cover": round(min(1.0, cov / span), 4) if span else 0,
                    "avg_w": round(wh / (cov / 3600), 1) if cov else None,
                    "peak_w": round(peak, 1) if peak is not None else None})
        if src["id"] == "corntrol":
            share = on_share(rr, "compressor", src["gap"], keep)
            out["compressor_on"] = round(share, 4) if share is not None else None
        if src["id"] == "coolroom":
            k = [r["kwh"] for r in rr if r.get("kwh") is not None]
            out["meter_kwh"] = round(k[-1] - k[0], 3) if len(k) > 1 and k[-1] >= k[0] else None
        for day, (e, s) in per.items():
            if day in by_day:
                dd = by_day[day]
                dd["kwh"][src["id"]] = round(e / 1000, 3)
                dd["cover"][src["id"]] = round(min(1.0, s / dd["span_s"]), 4) if dd["span_s"] else 0
        sources.append(out)

    latest_now = {}
    for rid in ("solar", "corntrol", "coolroom"):
        if rid in BY_ID and os.path.isdir(BY_ID[rid]["dir"]):
            r = latest(BY_ID[rid])
            if r:
                latest_now[rid] = r
    return {"from": frm, "to": to, "sources": sources, "days": days,
            "hours": "solar" if solar_only else "all",
            "solar_hours": round(span / 3600, 2) if solar_only else None,
            "now": latest_now, "server_time": now,
            "feeds": FEEDS.status() if FEEDS else None}



def power_baseline(install, min_cover=0.9, cmp_from=None, cmp_to=None, base_from=None, base_to=None):
    """Energy per whole day before and after a date, per source.

    A day counts only when its readings cover at least min_cover of the 24 h,
    so a day with the logger off half the time does not look like a saving.
    Today is left out because it is not finished."""
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    today = datetime.fromtimestamp(now / 1000, TZ).date()
    end = int(datetime(today.year, today.month, today.day, tzinfo=TZ).timestamp() * 1000)
    start = int(datetime(2026, 9, 1, tzinfo=TZ).timestamp() * 1000)
    summ = power_summary(start, end)
    yday = (today - timedelta(days=1)).isoformat()
    cmp_lo = max(install, cmp_from or install)
    cmp_hi = min(yday, cmp_to or yday)
    last_before = (datetime.strptime(install, "%Y-%m-%d").date() - timedelta(days=1)).isoformat()
    base_lo = base_from or "2000-01-01"
    base_hi = min(last_before, base_to or last_before)
    res = []
    for src in summ["sources"]:
        sid = src["id"]
        if src["kind"] == "batt" and not any(d["kwh"].get(sid) for d in summ["days"]):
            continue
        per = {"base": [], "after": []}
        for d in summ["days"]:
            v, c = d["kwh"].get(sid), d["cover"].get(sid, 0)
            if v is None or c < min_cover:
                continue
            if d["day"] < install:
                if base_lo <= d["day"] <= base_hi:
                    per["base"].append((d["day"], v))
            elif cmp_lo <= d["day"] <= cmp_hi:
                per["after"].append((d["day"], v))
        def stats(xs):
            if not xs:
                return {"n": 0, "avg": None, "total": 0, "min": None, "max": None, "first": None, "last": None}
            vals = [v for _, v in xs]
            return {"n": len(xs), "avg": round(sum(vals) / len(vals), 3), "total": round(sum(vals), 3),
                    "min": round(min(vals), 3), "max": round(max(vals), 3),
                    "first": xs[0][0], "last": xs[-1][0]}
        b, a = stats(per["base"]), stats(per["after"])
        ch = round(a["avg"] - b["avg"], 3) if a["avg"] is not None and b["avg"] is not None else None
        pct = round(ch / b["avg"] * 100, 1) if ch is not None and b["avg"] else None
        res.append({"id": sid, "label": src["label"], "kind": src["kind"],
                    "base": b, "after": a, "change_kwh_day": ch, "change_pct": pct,
                    "days": [{"day": d, "kwh": v, "after": i >= len(per["base"])}
                             for i, (d, v) in enumerate(per["base"] + per["after"])]})
    # where each whole day's plant energy came from: grid bought, the rest
    # from solar (and battery); a day counts when load and grid are both whole
    stack = []
    for d in summ["days"]:
        cl, cg = d["cover"].get("plant_load", 0), d["cover"].get("grid_buy", 0)
        load, grid = d["kwh"].get("plant_load"), d["kwh"].get("grid_buy")
        if load is None or grid is None or cl < min_cover or cg < min_cover:
            continue
        # every whole day is listed so the page can pick its own date range;
        # "out" = a whole day outside the chosen baseline / compare dates
        ph = ("base" if base_lo <= d["day"] <= base_hi else "out") if d["day"] < install else \
             ("after" if cmp_lo <= d["day"] <= cmp_hi else "out")
        cn = d["kwh"].get("corntrol") if d["cover"].get("corntrol", 0) >= min_cover else None
        stack.append({"day": d["day"], "phase": ph, "load": load, "grid": round(min(grid, load), 3),
                      "solar": round(max(0.0, load - grid), 3), "corntrol": cn})
    return {"install": install, "min_cover": min_cover, "until": today.isoformat(),
            "cmp_from": cmp_lo, "cmp_to": cmp_hi, "base_from": base_from, "base_to": base_hi,
            "sources": res, "stack": stack}


class Handler(BaseHTTPRequestHandler):
    server_version = "rooms/2.0"

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        for k, v in getattr(self, "_xh", []):
            self.send_header(k, v)
        self._xh = []
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _tok(self):
        for part in (self.headers.get("Cookie") or "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == WEB_COOKIE:
                return v
        return ""

    def _signed_in(self):
        return WEB.session(self._tok())

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, separators=(",", ":")))

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        path = u.path
        try:
            if path == "/api/auth/me":
                v = self._signed_in()
                if not v:
                    return self._json({"ok": False, "set": bool(WebAuth.stored())}, 401)
                return self._json({"ok": True, "user": v["u"], "exp": int(v["exp"] * 1000), "rem": v["rem"]})
            # every other /api/ address needs a signed-in session
            if path.startswith("/api/") and not self._signed_in():
                return self._json({"error": "sign in first"}, 401)

            if path == "/api/rooms":
                return self._json({
                    "rooms": [room_public(r) for r in ROOMS],
                    "tz_offset_hours": TZ.utcoffset(None).total_seconds() / 3600,
                })

            if path == "/api/days":
                room = pick_room(q)
                return self._json({
                    "room": room["id"], "days": list_days(room),
                    "tz_offset_hours": TZ.utcoffset(None).total_seconds() / 3600,
                })

            if path == "/api/latest":
                room = pick_room(q)
                return self._json({
                    "room": room["id"], "reading": latest(room),
                    "server_time": int(datetime.now(timezone.utc).timestamp() * 1000),
                })

            if path == "/api/readings":
                room = pick_room(q)
                now = int(datetime.now(timezone.utc).timestamp() * 1000)
                try:
                    to_ms = int(float(q.get("to", [now])[0]))
                    frm   = int(float(q.get("from", [to_ms - 3600_000])[0]))
                    mx    = int(float(q.get("max", [2000])[0]))
                except ValueError:
                    return self._json({"error": "from, to and max must be numbers"}, 400)
                if frm > to_ms:
                    frm, to_ms = to_ms, frm
                mx = max(10, min(mx, 20000))
                rows, total = readings(room, frm, to_ms, mx)
                return self._json({
                    "room": room["id"], "from": frm, "to": to_ms,
                    "count": len(rows), "total_in_range": total,
                    "fields": [c["key"] for c in room["channels"]],
                    "readings": rows, "server_time": now,
                })

            if path == "/api/gas/battery":
                # A window (from/to, in ms) lets the chart pan and zoom like the
                # others; `hours` stays for the quick 6h/24h/7d buttons.
                frm_q = q.get("from", [None])[0]
                to_q = q.get("to", [None])[0]
                if frm_q is not None and to_q is not None:
                    try:
                        f_ms, t_ms = float(frm_q), float(to_q)
                    except ValueError:
                        return self._json({"error": "from and to must be numbers"}, 400)
                    if t_ms <= f_ms:
                        return self._json({"error": "to must be after from"}, 400)
                    if (t_ms - f_ms) > 93 * 86400000.0:
                        return self._json({"error": "window too wide"}, 400)
                    return self._json({"points": gas_battery_range(f_ms / 1000.0,
                                                                   t_ms / 1000.0),
                                       "from": f_ms, "to": t_ms,
                                       "every_s": GAS_BATT_EVERY})
                try:
                    hours = float(q.get("hours", [24])[0])
                except ValueError:
                    return self._json({"error": "hours must be a number"}, 400)
                hours = max(1.0, min(hours, 24 * 31))
                return self._json({"points": gas_battery_points(hours),
                                   "hours": hours, "every_s": GAS_BATT_EVERY})

            if path == "/api/gas/broker":
                mode, host, port, user, password = gas_broker()
                dev = DEVICES.get("gas")
                def _c(conn):
                    if not conn:
                        return {}
                    return {"on": conn.wanted, "connected": conn.connected,
                            "host": conn.host, "port": conn.port,
                            "error": "" if conn.connected else conn.error}
                return self._json({
                    "mode": mode, "host": host, "port": port, "user": user,
                    "has_password": bool(password),
                    "shared_host": MQTT_HOST, "shared_port": MQTT_PORT,
                    "shared": _c(getattr(dev, "shared", None)),
                    "own": _c(getattr(dev, "own", None)),
                })

            if path == "/api/mail":
                st = mail_settings()
                c = mail_cred()
                return self._json({
                    "enabled": st["enabled"], "to": st["to"],
                    "hour": st["hour"], "minute": st["minute"], "rooms": st["rooms"],
                    "span": st["span"], "attach": st["attach"], "next_day": mail_day(st),
                    "last_sent": st["last_sent"], "last_ok": st["last_ok"],
                    "last_error": st["last_error"],
                    "account": {"set": bool(c), "user": (c or {}).get("user", ""),
                                "host": (c or {}).get("host", "")},
                    "rooms_available": [{"id": r["id"], "name": r["name"]} for r in ROOMS
                                        if not r.get("hidden") and os.path.isdir(r["dir"])]})

            if path == "/api/power/baseline":
                inst = q.get("install", ["2026-11-16"])[0]
                if not re.match(r"^\d{4}-\d{2}-\d{2}$", inst):
                    return self._json({"error": "install must be YYYY-MM-DD"}, 400)
                try:
                    mc = min(1.0, max(0.5, float(q.get("min_cover", ["0.9"])[0])))
                except ValueError:
                    mc = 0.9
                cf = q.get("cmp_from", [""])[0] or None
                ct = q.get("cmp_to", [""])[0] or None
                bf = q.get("base_from", [""])[0] or None
                bt = q.get("base_to", [""])[0] or None
                for v in (cf, ct, bf, bt):
                    if v and not re.match(r"^\d{4}-\d{2}-\d{2}$", v):
                        return self._json({"error": "dates must be YYYY-MM-DD"}, 400)
                return self._json(power_baseline(inst, mc, cf, ct, bf, bt))

            if path == "/api/power/solar-windows":
                now = int(datetime.now(timezone.utc).timestamp() * 1000)
                try:
                    to_ms = int(float(q.get("to", [now])[0]))
                    frm   = int(float(q.get("from", [to_ms - 86400_000])[0]))
                except ValueError:
                    return self._json({"error": "from and to must be numbers"}, 400)
                frm = max(frm, to_ms - 400 * 86400_000)
                rr = _solar_clean(_rows_between(BY_ID["solar"], frm, to_ms)) if "solar" in BY_ID else []
                return self._json({"from": frm, "to": to_ms, "threshold_w": SOLAR_ON_W,
                                   "has_data": any(r.get("generationPower") is not None for r in rr),
                                   "windows": solar_windows(rr)})

            if path == "/api/power/summary":
                now = int(datetime.now(timezone.utc).timestamp() * 1000)
                try:
                    to_ms = int(float(q.get("to", [now])[0]))
                    frm   = int(float(q.get("from", [to_ms - 86400_000])[0]))
                except ValueError:
                    return self._json({"error": "from and to must be numbers"}, 400)
                if frm > to_ms:
                    frm, to_ms = to_ms, frm
                frm = max(frm, to_ms - 400 * 86400_000)
                return self._json(power_summary(frm, to_ms, q.get("hours", ["all"])[0] == "solar"))

            if READONLY and path.startswith("/api/control"):
                return self._json({"error": "this site is view only"}, 403)

            if path == "/api/control/auto":
                room = pick_room(q)
                dev = DEVICES.get(room["id"])
                if not dev:
                    return self._json({"room": room["id"], "available": False})
                out = dev.auto_snapshot()
                out.update({"room": room["id"], "available": True})
                return self._json(out)

            if path == "/api/control/state":
                room = pick_room(q)
                dev = DEVICES.get(room["id"])
                if not dev:
                    return self._json({"room": room["id"], "available": False})
                out = dev.snapshot()
                out.update({"room": room["id"], "available": True,
                            "password_set": bool(Guard.stored()),
                            "commands": {k: list(v["values"]) for k, v in Device.COMMANDS.items()},
                            "command_ranges": {k: list(v["range"]) for k, v in Device.COMMANDS.items()
                                               if v.get("range")}})
                return self._json(out)

            if path in ("/", "/index.html"):
                f = os.path.join(HERE, "index.html")
                if not os.path.exists(f):
                    return self._send(404, "index.html not found next to coolroom_api.py",
                                      "text/plain; charset=utf-8")
                with open(f, "rb") as fh:
                    return self._send(200, fh.read(), "text/html; charset=utf-8")

            return self._send(404, "not found", "text/plain; charset=utf-8")

        except Exception as e:                       # never take the server down
            sys.stderr.write(f"error handling {path}: {e!r}\n")
            return self._json({"error": "internal error"}, 500)

    do_HEAD = do_GET

    def _ip(self):
        return self.client_address[0]

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 16384:
                return self._json({"ok": False, "error": "request too large"}, 413)
            try:
                body = json.loads(self.rfile.read(n) or b"{}")
                if not isinstance(body, dict):
                    raise ValueError
            except ValueError:
                return self._json({"ok": False, "error": "send JSON"}, 400)
            # a page on another site cannot set this header without asking first,
            # and this server never says yes to that question
            if self.headers.get("X-Requested-With") != "coolroom":
                return self._json({"ok": False, "error": "missing header"}, 403)

            if path == "/api/auth/login":
                code, msg, info = WEB.login(self._ip(), str(body.get("user") or ""),
                                            str(body.get("password") or ""), bool(body.get("remember")))
                if code != 200:
                    sys.stderr.write(f"web sign-in refused from {self._ip()}: {msg}\n")
                    return self._json({"ok": False, "message": msg}, code)
                ck = f"{WEB_COOKIE}={info['tok']}; Path=/; HttpOnly; SameSite=Strict"
                if info["rem"]:
                    ck += f"; Max-Age={info['ttl']}"
                self._xh = [("Set-Cookie", ck)]
                return self._json({"ok": True, "user": info["u"], "exp": int(info["exp"] * 1000), "rem": info["rem"]})

            if path == "/api/auth/logout":
                WEB.logout(self._tok())
                self._xh = [("Set-Cookie", f"{WEB_COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0")]
                return self._json({"ok": True})

            if path.startswith("/api/") and not self._signed_in():
                return self._json({"ok": False, "error": "sign in first"}, 401)

            if path == "/api/gas/broker":
                try:
                    gas_broker_save(str(body.get("mode") or ""), body.get("host"),
                                    body.get("port"), body.get("user"),
                                    str(body.get("password") or ""))
                except ValueError as e:
                    return self._json({"ok": False, "message": str(e)}, 400)
                dev = DEVICES.get("gas")
                mode = dev.apply_broker() if dev else gas_broker()[0]
                return self._json({"ok": True, "mode": mode})

            if path == "/api/mail":
                st = mail_settings()
                st["enabled"] = bool(body.get("enabled"))
                st["to"] = str(body.get("to") or "")[:300]
                try:
                    st["hour"] = max(0, min(23, int(body.get("hour", st["hour"]))))
                    st["minute"] = max(0, min(59, int(body.get("minute", st["minute"]))))
                except (TypeError, ValueError):
                    return self._json({"ok": False, "message": "bad time"}, 400)
                if body.get("span") in ("yesterday", "today"):
                    st["span"] = body["span"]
                if "attach" in body:
                    st["attach"] = bool(body.get("attach"))
                rooms = body.get("rooms")
                if isinstance(rooms, list):
                    st["rooms"] = [str(r) for r in rooms if str(r) in BY_ID]
                if st["enabled"] and not mail_addresses(st["to"]):
                    return self._json({"ok": False,
                                       "message": "that does not look like an e-mail address"}, 400)
                try:
                    mail_save(st)
                except RuntimeError as e:
                    sys.stderr.write(f"mail settings not saved: {e}\n")
                    return self._json({"ok": False, "message": str(e)}, 500)
                return self._json({"ok": True, "addresses": mail_addresses(st["to"]),
                                   "account_set": bool(mail_cred())})

            if path == "/api/mail/test":
                st = mail_settings()
                to = mail_addresses(body.get("to") if body.get("to") is not None else st["to"])
                try:
                    day = mail_day(st)
                    if to != mail_addresses(st["to"]):
                        st = dict(st, to=", ".join(to))
                    subject = mail_send_day(day, st, prefix="[test] ")
                    return self._json({"ok": True, "sent_to": to, "subject": subject, "day": day})
                except Exception as e:
                    sys.stderr.write(f"test mail failed: {e!r}\n")
                    return self._json({"ok": False, "message": str(e)}, 400)

            if READONLY and path.startswith("/api/control"):
                return self._json({"error": "this site is view only"}, 403)

            if path == "/api/control/unlock":
                code, msg, tok = GUARD.unlock(self._ip(), str(body.get("password") or ""))
                control_log(self._ip(), "-", "unlock", "", msg)
                out = {"ok": code == 200, "message": msg}
                if tok:
                    out.update({"token": tok, "ttl_s": TOKEN_TTL})
                return self._json(out, code)

            if path == "/api/control/lock":
                GUARD.drop(str(body.get("token") or ""))
                return self._json({"ok": True})

            if path == "/api/control/auto":
                room = BY_ID.get(str(body.get("room") or ""))
                dev = DEVICES.get(room["id"]) if room else None
                if not dev:
                    return self._json({"ok": False, "error": "this room has no controls"}, 404)
                if not GUARD.valid(str(body.get("token") or "")):
                    return self._json({"ok": False, "error": "locked \u2014 enter the control password",
                                       "locked": True}, 401)
                code, msg = dev.send_auto(body.get("cfg"))
                control_log(self._ip(), room["id"], "auto-settings", "", msg)
                return self._json({"ok": code == 200, "message": msg} if code == 200
                                  else {"ok": False, "error": msg}, code)

            if path == "/api/control/check":
                room = BY_ID.get(str(body.get("room") or ""))
                dev = DEVICES.get(room["id"]) if room else None
                if not isinstance(dev, GasDevice):
                    return self._json({"ok": False, "error": "this room has no sensor check"}, 404)
                code, msg = dev.send_check()        # harmless, so sign-in is enough
                return self._json({"ok": code == 200, "message": msg} if code == 200
                                  else {"ok": False, "error": msg}, code)

            if path == "/api/control/timings":
                room = BY_ID.get(str(body.get("room") or ""))
                dev = DEVICES.get(room["id"]) if room else None
                if not isinstance(dev, GasDevice):
                    return self._json({"ok": False, "error": "this room has no step timings"}, 404)
                if not GUARD.valid(str(body.get("token") or "")):
                    return self._json({"ok": False, "error": "locked \u2014 enter the control password",
                                       "locked": True}, 401)
                code, msg = dev.send_timings(body.get("cfg"))
                control_log(self._ip(), room["id"], "timings",
                            json.dumps(body.get("cfg"), separators=(",", ":"))[:200], msg)
                return self._json({"ok": code == 200, "message": msg} if code == 200
                                  else {"ok": False, "error": msg}, code)

            if path == "/api/control/cmd":
                room = BY_ID.get(str(body.get("room") or ""))
                dev = DEVICES.get(room["id"]) if room else None
                if not dev:
                    return self._json({"ok": False, "error": "this room has no controls"}, 404)
                if not GUARD.valid(str(body.get("token") or "")):
                    return self._json({"ok": False, "error": "locked \u2014 enter the control password",
                                       "locked": True}, 401)
                cmd, val = str(body.get("cmd") or ""), body.get("value")
                code, msg = dev.send(cmd, val)
                control_log(self._ip(), room["id"], cmd, val, msg)
                return self._json({"ok": code == 200, "message": msg} if code == 200
                                  else {"ok": False, "error": msg}, code)

            return self._json({"ok": False, "error": "not found"}, 404)
        except Exception as e:
            sys.stderr.write(f"error handling POST {path}: {e!r}\n")
            return self._json({"ok": False, "error": "internal error"}, 500)

    def log_message(self, fmt, *args):
        sys.stderr.write("%s %s\n" % (self.log_date_time_string(), fmt % args))


def set_web_login_cli():
    print("Set the dashboard sign-in (username and password for the web page and its data).")
    user = input("Username: ").strip()
    if not user:
        print("Empty username — nothing changed."); return 1
    p1 = getpass.getpass("New password: ")
    p2 = getpass.getpass("Type it again: ")
    if len(p1) < 8:
        print("Use at least 8 characters — nothing changed."); return 1
    if p1 != p2:
        print("The two entries differ — nothing changed."); return 1
    d = Guard.make(p1); d["user"] = user
    with open(WEB_LOGIN_FILE, "w", encoding="utf-8") as fh:
        json.dump(d, fh)
    os.chmod(WEB_LOGIN_FILE, 0o600)
    try:
        os.remove(WEB_SESS_FILE)            # everyone signs in again with the new password
    except OSError:
        pass
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        st = os.stat(HERE)
        os.chown(WEB_LOGIN_FILE, st.st_uid, st.st_gid)
    print("Saved to", WEB_LOGIN_FILE, "— now restart the service:")
    print("  sudo systemctl restart coolroom")
    return 0


def set_gas_broker_cli():
    """Point the gas node's MQTT connection at its own broker."""
    print("Set the broker the GAS node uses. The cool room is not affected.")
    print("This can also be done on the dashboard: Settings > Gas broker.")
    mode, host0, port0, user0, _pw0 = gas_broker()
    print()
    print("  1  shared  - the same broker as everything else (%s)" % MQTT_HOST)
    print("  2  own     - the private broker only")
    print("  3  both    - listen on the two at once (safe while moving the node)")
    pick = input("Which [%s]: " % mode).strip().lower()
    mode = {"1": "shared", "2": "own", "3": "both"}.get(pick, pick or mode)
    if mode not in GAS_MODES:
        print("Not one of the three - nothing changed.")
        return 1
    host, port, user, pw = host0, port0, user0, ""
    if mode != "shared":
        host = input("Broker host [%s]: " % (host0 or "127.0.0.1")).strip() or host0 or "127.0.0.1"
        port = input("Port [%d]: " % (port0 or 1883)).strip() or (port0 or 1883)
        user = input("User name [%s]: " % (user0 or "none")).strip() or user0
        pw = getpass.getpass("Password (empty keeps the saved one): ") if user else ""
    try:
        gas_broker_save(mode, host, port, user, pw)
    except ValueError as e:
        print("Not saved:", e)
        return 1
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        st = os.stat(HERE)
        os.chown(GAS_BROKER_FILE, st.st_uid, st.st_gid)
    print("Saved to", GAS_BROKER_FILE, "- mode", mode)
    print("Now restart the service:  sudo systemctl restart coolroom")
    return 0


def main():
    global FEEDS
    if "--set-control-password" in sys.argv:
        sys.exit(set_password_cli())
    if "--set-web-login" in sys.argv:
        sys.exit(set_web_login_cli())
    if "--set-mail" in sys.argv:
        sys.exit(set_mail_cli())
    if "--set-gas-broker" in sys.argv:
        sys.exit(set_gas_broker_cli())
    if "--mail-now" in sys.argv:                 # send today's summary and stop
        try:
            print("sent:", mail_send_day(datetime.now(TZ).strftime("%Y-%m-%d")))
            sys.exit(0)
        except Exception as e:
            print("failed:", e)
            sys.exit(1)
    if _only or READONLY:
        print("  mode      %s%s" % (("rooms: " + ", ".join(r["id"] for r in ROOMS)) if _only else "all rooms",
                                    ", VIEW ONLY" if READONLY else ""), flush=True)
    feed_rooms = [r for r in ROOMS if r.get("feed")]
    if feed_rooms and os.environ.get("COOLROOM_FEEDS_OFF") != "1":
        FEEDS = FeedLogger(feed_rooms)
        FEEDS.start()
        print(f"  feeds     {', '.join(r['feed']['topic'] for r in feed_rooms)} -> {FEED_DIR}", flush=True)
    live = [r for r in ROOMS if os.path.isdir(r["dir"])]
    if not live:
        sys.stderr.write("none of the data folders exist:\n" +
                         "".join(f"  {r['dir']}\n" for r in ROOMS))
        sys.exit(1)
    for r in ROOMS:
        if os.path.isdir(r["dir"]):
            d = list_days(r)
            print(f"  {r['id']:9s} {r['dir']}  days={len(d)}"
                  f"{' (' + d[0] + ' to ' + d[-1] + ')' if d else ''}", flush=True)
        else:
            print(f"  {r['id']:9s} {r['dir']}  MISSING - room hidden", flush=True)
    for r in ROOMS:
        if r.get("control") and os.path.isdir(r["dir"]):
            DEVICES[r["id"]] = (GasDevice if r["control"].get("kind") == "gas" else Device)(r)
            DEVICES[r["id"]].mqtt.start()
            _d = DEVICES[r['id']]
            _h = (", ".join(f"{c.host}:{c.port}" for c in _d.mqtt.live) or "-") \
                if isinstance(_d.mqtt, MqttGroup) else f"{_d.mqtt.host}:{_d.mqtt.port}"
            print(f"  {r['id']:9s} control via {_h} {r['control']['base']}"
                  f"  password {'set' if Guard.stored() else 'NOT SET - controls off'}", flush=True)
    print(f"  sign-in   {'set for ' + WebAuth.stored()['user'] if WebAuth.stored() else 'NOT SET - nobody can open the data'}", flush=True)
    _ms = mail_settings()
    print(f"  daily mail {'on, ' + '%02d:%02d' % (_ms['hour'], _ms['minute']) + ' to ' + (_ms['to'] or '(no address)') if _ms['enabled'] else 'off'}"
          f"  account {'set' if mail_cred() else 'NOT SET - run --set-mail'}", flush=True)
    threading.Thread(target=mail_loop, daemon=True, name="mail").start()
    print(f"rooms api listening on port {PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
