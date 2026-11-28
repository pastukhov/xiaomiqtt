# xiaomiqtt · Xiaomi Home → MQTT

**Русский** · [English](README.en.md)

Шлюз для камер Xiaomi `chuangmi.camera.ipc020`. Получает видео по TUTK/UDP в локальной сети, публикует JPEG в MQTT и даёт управлять настройками камер. Один поток превью могут одновременно использовать веб-панель, Home Assistant и детектор людей для YAIC.

**Где нужен интернет.** Шлюз использует Xiaomi Home в регионе **China** для входа, поиска устройств, получения параметров видеосессии, чтения журнала событий и настроек. Открытие новой видеосессии требует доступа к Xiaomi. Сам видеопоток идёт от камеры по LAN. Веб-панель и локальный детектор работают через MQTT и обходятся без аккаунта Xiaomi.

## Первый JPEG за один запуск

Понадобятся Linux с Docker, доступ к IP камеры по LAN и аккаунт Xiaomi Home, к которому привязана камера. Для команды `photo` брокер не требуется.

```bash
git clone https://github.com/pastukhov/xiaomiqtt.git
cd xiaomiqtt
docker build -t xiaomiqtt .
mkdir -p local
cp config.example.toml local/config.toml
cp endpoints.env.example local/endpoints.env
```

В примере включён автопоиск. После QR-входа шлюз получает список камер из вашего Xiaomi Home. Вводить их IP-адреса не требуется.

```bash
xcam() {
  docker run --rm --env-file "$PWD/local/endpoints.env" --network host --user "$(id -u):$(id -g)" \
    -v "$PWD/local:/config" xiaomiqtt -c /config/config.toml "$@"
}
xcam login --qr-image /config/login-qr.png
```

Пока команда ожидает, откройте **`local/login-qr.png`** на компьютере и отсканируйте код в Xiaomi Home. При работе по SSH файл можно скопировать с сервера во время ожидания. После подтверждения команда сохранит `local/login.json` с правами `0600` и удалит QR-код. В том же терминале получите кадр:

```bash
xcam discover
xcam photo /config/first.jpg
file local/first.jpg
```

Результат — обычный JPEG в **`local/first.jpg`**. Каталог `local/` исключён из Git и контекста сборки Docker.

## Как подключаются новые камеры

При запуске `mqtt` и каждые 60 секунд шлюз ищет поддерживаемые камеры в регионе China. Когда камера появляется в аккаунте с доступным локальным IPv4, шлюз подключает её, а панель получает новый источник через MQTT. При смене адреса обновляется подключение этой камеры. Постоянное имя вида `cam-0123456789ab` вычисляется из ID устройства. Если список Xiaomi временно недоступен, текущие камеры продолжают работать.

Команда `discover` выводит имя источника, IP, модель и постоянный ID. Для понятного имени добавьте в `[cameras]` строку `front = "cam-0123456789ab"` со своим ID и перезапустите шлюз. Тогда командой `xcam photo front /config/front.jpg` можно выбрать именно эту камеру. При желании ограничьте шлюз указанными камерами через `[xiaomi].auto_discover = false`.

## Подключить MQTT и посмотреть камеры

В `local/endpoints.env` задайте `XIAOMIQTT_MQTT_HOST` и `XIAOMIQTT_MQTT_PORT` вашего брокера MQTT 5. Эти переменные читают шлюз, панель и детектор. В примере уже включены превью и настройки. Для брокера с авторизацией передайте `XIAOMIQTT_MQTT_USERNAME` и `XIAOMIQTT_MQTT_PASSWORD` через окружение.

```bash
docker run -d --env-file "$PWD/local/endpoints.env" --name xiaomiqtt-gateway --restart unless-stopped --network host \
  --user "$(id -u):$(id -g)" -e XIAOMIQTT_MQTT_USERNAME -e XIAOMIQTT_MQTT_PASSWORD \
  -v "$PWD/local:/config:ro" xiaomiqtt

docker run --rm --env-file "$PWD/local/endpoints.env" --network host -e XIAOMIQTT_MQTT_USERNAME -e XIAOMIQTT_MQTT_PASSWORD \
  -v "$PWD/local/config.toml:/config/config.toml:ro" xiaomiqtt \
  -c /config/config.toml web
```

Откройте [веб-панель](http://127.0.0.1:8097) на хосте. Она показывает превью всех камер и подтверждение после изменения настройки. Если панель работает на сервере, выполните на компьютере `ssh -L 8097:127.0.0.1:8097 user@server`, затем откройте тот же адрес.

| Что нужно получить | Топик для камеры `front` | Формат |
| --- | --- | --- |
| Превью | `xiaomi/front/preview/frame` | Бинарный JPEG, QoS 0 |
| Событие | `xiaomi/front/event` | JSON с `event_type` и `event_id`, QoS 1 |
| Снимок для YAIC | `yaic/input/front/image` | JSON с `device`, `event_id` и JPEG в `image_b64`, QoS 1 |
| Настройки и результат записи | `xiaomi/front/settings`, `…/settings/set`, `…/settings/result` | Последнее состояние хранится на брокере. Команда и ответ передаются без retain |

## Адреса через окружение

Переменные окружения имеют приоритет над TOML. Для панели явные аргументы `--host` и `--port` имеют высший приоритет. После редактирования env-файла пересоздайте контейнеры. [Пример env-файла](endpoints.env.example)

| Переменная | Назначение |
| --- | --- |
| `XIAOMIQTT_MQTT_HOST`, `XIAOMIQTT_MQTT_PORT`, `XIAOMIQTT_MQTT_TLS` | Адрес брокера, порт и TLS (`true` или `false`) |
| `XIAOMIQTT_PYRAMID_URL` | Полный HTTP(S)-адрес сервиса Pyramid с путём `/detect` |
| `XIAOMIQTT_WEB_HOST`, `XIAOMIQTT_WEB_PORT` | IP и порт панели (по умолчанию `127.0.0.1:8097`). При привязке к LAN управление камерами доступно клиентам этой сети. |
| `XIAOMIQTT_CAMERAS` | Необязательный JSON-объект с именами камер и IPv4 либо стабильными ID. Заменяет секцию `[cameras]`. При автопоиске адреса приходят из Xiaomi Home. |

## Home Assistant и обнаружение людей

Шлюз, панель и детектор могут подключаться напрямую к одному брокеру. Чтобы только детектор людей отправлял автоматические снимки в YAIC, задайте `journal_events = false` в `[xiaomi]` у шлюза. Ручная команда `mqtt --snapshot` продолжит работать.

- **Home Assistant.** Включите `home_assistant = true` и `preview = true` в `[mqtt]`, затем перезапустите шлюз. MQTT Discovery создаст устройство с камерой и, при включённом `settings`, элементами управления. В этом режиме JPEG публикуются и при закрытой веб-панели. [Настройка Home Assistant](docs/usage.ru.md#home-assistant)
- **YAIC и AI Pyramid.** Отдельный процесс `xiaomiqtt -c detector.toml detect` читает непрерывное MQTT-превью, проверяет движение на CPU и отправляет кадр на NPU Pyramid при движении. При обнаружении человека публикует `person_detected` и тот же JPEG с общим `event_id`. Требуется работающий HTTP-сервис `POST /detect` на Pyramid. [Конфигурация и формат ответа](docs/usage.ru.md#локальное-обнаружение-людей)

[Справочник по настройкам, правам MQTT и диагностике](docs/usage.ru.md) · [Пример конфигурации](config.example.toml) · [Лицензия MIT](LICENSE) · [Происхождение протокольного кода](NOTICE)
