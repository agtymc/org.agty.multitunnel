# Запуск сервера MultiTunnel

Скопируйте собранный бинарник `mutltunnel-server` и серверный `config.json` в каталог на машине, где будет работать сервер. Если конфига ещё нет, скопируйте [серверный шаблон](../server/config.example.json) под именем `config.json`. Выполняйте команды из этого каталога.

## Пример расположения файлов на VPS

```text
/home/username/multitunnel-server/
├── mutltunnel-server
├── config.json
└── .tls/
    ├── server.crt
    └── server.key
```

```bash
cd /home/username/multitunnel-server
```

## Токен и TLS

Клиент и сервер читают один и тот же `token` из своих `config.json`. Чтобы сгенерировать токен, выполните:

```bash
./mutltunnel-server -generate-token
```

Команда печатает токен и завершается до запуска сервера. При смене токена запишите новое значение в поле `token` на верхнем уровне серверного конфига и используйте то же значение в [конфиге клиента](RUN_CLIENT.md#настройки-и-tls).

Серверу нужны `tls.cert_file` и `tls.key_file`. Относительные пути отсчитываются от каталога, где лежит `config.json`. В шаблоне указаны `.tls/server.crt` и `.tls/server.key`.

Для самоподписанного сертификата укажите в `VPS_IP` реальный IP-адрес, по которому клиент подключается к VPS. В примере используется адрес `203.0.113.10`.

```bash
umask 077
mkdir -p .tls
VPS_IP=203.0.113.10
openssl req -x509 -newkey rsa:3072 -nodes -days 365 \
  -subj "/CN=$VPS_IP" \
  -addext "subjectAltName=IP:$VPS_IP" \
  -addext 'extendedKeyUsage=serverAuth' \
  -keyout .tls/server.key -out .tls/server.crt
```

Передайте клиенту `server.crt` для [настройки доверия](RUN_CLIENT.md#настройки-и-tls). Закрытый ключ остаётся на сервере.

## Конфигурация и запуск

В `config.json` задайте `listen_address`. Для локальной проверки это может быть `127.0.0.1:9000`, если выход входного прокси тоже может подключиться к этому адресу. Для VPS выберите интерфейс и порт, доступные входным прокси. Настройка `egress` определяет, как сервер подключается к конечным адресам.

В примере адрес VPS для входных прокси — `203.0.113.10:9000`, а сервер слушает порт `9000` на всех интерфейсах. Укажите реальный IP VPS в клиентском конфиге и сертификате. [Схема и пример клиентского конфига](RUN_CLIENT.md#схема-соединения)

```json
{
  "listen_address": ":9000",
  "token": "ВАШ_ТОКЕН",
  "tls": {
    "cert_file": ".tls/server.crt",
    "key_file": ".tls/server.key"
  },
  "egress": {
    "mode": "direct"
  }
}
```

Проверить структуру конфига и запустить сервер можно отдельными командами.

```bash
./mutltunnel-server -config config.json -check-config
./mutltunnel-server -config config.json
```

После успешного запуска сервер пишет `server listening` и адрес прослушивания. Нажмите `Ctrl+C`, чтобы завершить сервер.
