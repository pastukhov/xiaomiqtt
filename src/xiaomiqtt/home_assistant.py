"""Home Assistant device discovery for one configured Xiaomi camera."""

import hashlib
import json

from .camera import MODEL, camera_display_name
from .settings import PROPERTIES

NAMES = {
  "on": "Спящий режим",
  "night_shot": "Ночное видение",
  "image_rollover": "Поворот кадра",
  "time_watermark": "Дата и время на кадре",
  "wdr_mode": "Широкий динамический диапазон",
  "glimmer_full_color": "Цвет при слабом свете",
  "recording_mode": "Запись",
  "motion_tracking": "Отслеживание движения",
}
CHOICES = {
  "night_shot": ("Авто", "Выключено", "Включено"),
  "image_rollover": ("0°", "180°"),
  "recording_mode": ("Выключена", "Непрерывная", "По движению"),
}


def setting_component(topics, device_id, name, values):
  read_only = name == "motion_tracking"
  setting = {
    "name": NAMES[name],
    "unique_id": f"{device_id}_{name}",
    "state_topic": topics.settings,
    "entity_category": "diagnostic" if read_only else "config",
    "qos": 1,
  }
  if not read_only:
    setting.update(command_topic=topics.settings + "/set", optimistic=False, retain=False)
  value = f"value_json.get('{name}')"
  if values is None:
    raw_on = name != "on"
    setting["value_template"] = (
      "{{ 'ON' if " + value + " is sameas " + json.dumps(raw_on) + " else "
      "'OFF' if " + value + " is sameas " + json.dumps(not raw_on) + " else 'None' }}"
    )
    if read_only:
      setting.update(platform="binary_sensor")
    else:
      setting.update(
        platform="switch", state_on="ON", state_off="OFF",
        payload_on=json.dumps({name: raw_on}), payload_off=json.dumps({name: not raw_on}),
      )
  else:
    options = CHOICES[name]
    by_label = json.dumps(dict(zip(options, values, strict=True)), ensure_ascii=False)
    by_value = json.dumps(dict(zip(map(str, values), options, strict=True)), ensure_ascii=False)
    setting.update(
      platform="select", options=list(options),
      value_template="{{ " + by_value + ".get(" + value + "|string, 'None') }}",
      command_template=(
        "{% set allowed = " + by_label + " %}"
        "{{ ('{\"" + name + "\":' ~ allowed[value] ~ '}') if value in allowed else '{}' }}"
      ),
    )
  return setting


def discovery(topics, *, settings, bridge_status_topic=""):
  namespace = f"{topics.prefix}{topics.source}"
  digest = hashlib.sha256(namespace.encode()).hexdigest()[:10]
  device_id = f"xiaomiqtt_{topics.source}_{digest}"
  components = {
    "camera": {
      "platform": "camera", "name": None, "unique_id": f"{device_id}_camera",
      "topic": topics.preview_frame, "encoding": "", "qos": 0,
    },
  }
  if settings:
    components.update({
      name: setting_component(topics, device_id, name, values)
      for name, (_, values) in PROPERTIES.items()
    })
    for direction, label in (("left", "Влево"), ("right", "Вправо")):
      key = f"pan_{direction}"
      components[key] = {
        "platform": "button", "name": label, "unique_id": f"{device_id}_{key}",
        "icon": f"mdi:arrow-{direction}", "command_topic": topics.settings + "/set",
        "qos": 0, "retain": False, "payload_press": direction,
        "command_template": (
          "{% set ts = utcnow() %}"
          '{"pan":"{{ value }}","request_id":"ha-{{ ts.strftime(\'%Y%m%d%H%M%S%f\') }}",'
          '"expires_at":{{ ts.timestamp() | int + 15 }}}'
        ),
      }
  payload = {
    "device": {
      "identifiers": [device_id], "name": camera_display_name(topics.source),
      "manufacturer": "Xiaomi", "model": MODEL,
    },
    "origin": {"name": "xiaomiqtt"},
    "availability": [{"topic": topics.status, "value_template": "{{ value_json.status }}"}],
    "components": components,
  }
  if bridge_status_topic:
    payload["availability_mode"] = "all"
    payload["availability"].append({
      "topic": bridge_status_topic, "payload_available": "1", "payload_not_available": "0",
    })
  return f"homeassistant/device/{device_id}/config", payload
