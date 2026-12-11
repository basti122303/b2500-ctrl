# b2500-ctrl
Control a Marstek B2500D storage manually (not in auto-mode) by continuously requesting total consumption/feed-in and adjusting the output power of the storage as needed.
This is based on https://github.com/tomquist/hame-relay (to talk to the B2500D) and (in my case, anything else is fine too) Volkszaehler (https://volkszaehler.org) to measure and calculate the total
consumption. A local MQTT server is needed as well.
The script b2500d_ctrl.pl must run continuously (control via service file), it will listen for current MQTT status responses from b2500d and poll the VZ server for current
consumption - from this calculate the actual energy demand and adjust the (time-based) storage output power.

The b2500d_mqtt.pl script can be started from a vzlogger (or whichever way else) and will request a status string from the storage via MQTT. The extracted metric values will be sent to the VZ server.
At the same time the b2500d_ctrl.pl script just subsribes to the same status responses and consumes them as described above.

Update: If the script stops working after communication problems (I had HTTP 599 timeout errors when calling VZ, then obviously also the MQTT connection is impacted), apply this patch: https://github.com/Juerd/Net-MQTT-Simple/issues/29

## Configuration
b2500d_ctrl.pl and b2500d_mqtt.pl read their settings from the same config file, by default `/etc/b2500d/b2500.conf`.
Another file can be given as the first argument: `b2500d_ctrl.pl /path/to/b2500.conf`.

Install:
```
mkdir -p /etc/b2500d
cp b2500.conf.example /etc/b2500d/b2500.conf
chown root:vzlogger /etc/b2500d/b2500.conf   # group = user the service runs as
chmod 0640 /etc/b2500d/b2500.conf            # contains the MQTT password
```

Format:
- `key = value`, one per line
- `#` starts a comment (whole line, or after whitespace behind a value)
- quotes and a trailing `;` are optional; quote values containing ` #`
- `$key` or `${key}` is replaced by the value of another key (not in `mqttPw`)

Required keys:

| key | meaning |
|---|---|
| `mac` | MAC of the B2500D (lowercase, no colons) |
| `mqttUser`, `mqttPw` | MQTT login |
| `vzUuid` | UUID of the VZ channel (aggregated consumption/production) |
| `vzBaseUrl` | VZ data URL, must contain the UUID, e.g. `http://<host>/data/${vzUuid}.json?tuples=5` (old name `vzUrl` is accepted too) |

All other keys are optional and keep their built-in default if not set:
`debug`, `interval`, `turnOffLimit`, `turnOnLimit`, `hysteresis`, `pMax`, `pMin`,
`startWinter`, `startSummer`, `dodWinter`, `dodSummer`, `Pdelta`, `winterChargeTarget`,
`stateFile`, `logFile`, `mqttServer`, `vzDeltaT`.
See `b2500.conf.example` for their meaning and defaults.

b2500d_mqtt.pl uses `mac`, `mqttServer`, `mqttUser`, `mqttPw` and its own optional keys
`meterDebug`, `meterTimeout`, `meterLogFile`; it ignores all other keys.

The script stops with an error on unknown keys, missing required keys, non-numeric values
for numeric keys, dates not in `MM-DD` format and a `vzBaseUrl` not containing `vzUuid`.
Restart the b2500d_ctrl service after changing the config (b2500d_mqtt.pl reads it on every run).
