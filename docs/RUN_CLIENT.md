# Запуск клиента MultiTunnel

Скопируйте собранный бинарник `multitunnel-client` и клиентский `config.json` в каталог на машине, где будет работать клиент. Если конфига ещё нет, скопируйте [клиентский шаблон](../client/config.example.json) под именем `config.json`. Выполняйте команды из этого каталога. Перед запуском клиента [настройте и запустите сервер](RUN_SERVER.md).

## Пример расположения файлов на локальной машине

```text
/home/username/multitunnel-client/
├── multitunnel-client
├── config.json
└── .tls/
    └── ca.crt
```

## Схема соединения

```mermaid
flowchart LR
    App["Приложение на локальной машине"] -->|"SOCKS5 :1080 или HTTP :8080"| Client["Клиент MultiTunnel"]
    Client --> Proxy["Внешний SOCKS5-прокси"]
    Proxy -->|"TCP :9000"| Server["Удаленный сервер MultiTunnel"]
    Server -->|"direct или SOCKS5-выход"| Target["Назначение"]
```

Клиент устанавливает TLS до сервера MultiTunnel через внешние прокси из `tunnels` или напрямую. При нескольких записях в `tunnels` клиент открывает отдельное соединение через каждый прокси.

## Настройки и TLS

В `config.json` задайте `server_address`, настройки локальных прокси в `socks_http_proxy` и способ подключения к серверу. Для туннелей через прокси заполните `tunnels`. Для прямых туннелей задайте `"tunnels": null` и укажите их число в `direct_tunnels`. В поле `token` на верхнем уровне укажите то же значение, что и на сервере.

Укажите в `server_address` адрес сервера, доступный со стороны каждого входного прокси или с машины клиента при прямом подключении. Если прокси подключается к серверу с другой машины, `127.0.0.1` будет указывать на loopback той машины.

Клиент использует прокси из `tunnels` только для подключения к `server_address`. Запросы приложений через локальные SOCKS5 и HTTP передаются только через сессию MultiTunnel, прошедшую TLS и аутентификацию. Пока зарегистрированных туннелей нет, трафик приложений не уходит ни напрямую с клиента, ни через входные прокси в обход сервера. Это правило действует для приложений, которые используют локальные прокси MultiTunnel.

Клиент проверяет TLS-сертификат по `tls.ca_file`, если путь указан. Относительный путь отсчитывается от каталога, где лежит `config.json`. Если сервер использует самоподписанный сертификат из [серверной инструкции](RUN_SERVER.md#токен-и-tls), поместите полученный `server.crt` в `.tls/ca.crt` рядом с клиентским конфигом и задайте `tls.ca_file` со значением `.tls/ca.crt`. IP в `server_address` должен совпадать с IP в `subjectAltName` сертификата. В этом случае `tls.server_name` можно опустить.

Если сертификат сервера подписан доверенным CA из системного хранилища клиента, опустите `tls.ca_file`. Если `tls.server_name` опущен, клиент сверяет сертификат с именем хоста или IP из `server_address`.

### Если поле пропущено или равно null

| Поле | Поведение |
| --- | --- |
| `server_address` | Обязательный адрес сервера в формате `host:port`. |
| `socks_http_proxy` | Обязательны `address` и два разных порта `socks5_port` и `http_port`. |
| `tunnels` | При `null` или отсутствии поля клиент использует `direct_tunnels`. Заданный массив должен содержать хотя бы один прокси с полями `type`, `address` и `port`. |
| `direct_tunnels` | Обязательное положительное целое число в прямом режиме. Если `tunnels` задан массивом, значение `direct_tunnels` игнорируется. |
| `token` | Пустое значение допускается в режиме `-check-config`. Для запуска нужен токен сервера. |
| `tls` | Клиент проверяет сертификат по системному хранилищу CA и имени или IP из `server_address`. |
| `logging` | Уровень `info`, файл `logs/client.log`. Ротация при 20 МиБ, до пяти копий и до семи дней хранения. |
| `diagnostics` | Клиент создаёт Unix-сокет по стандартному пути. |
| `password` в `socks_http_proxy` или `tunnels` | Прокси используется без аутентификации. При заданном пароле нужен `login`. |

Пример для удаленного сервера `203.0.113.10:9000`, внешнего SOCKS5 `proxy.example.com:1080` и сертификата из серверной инструкции. Подставьте свои адреса и укажите тот же `token`, что и на сервере.

```json
{
  "server_address": "203.0.113.10:9000",
  "token": "ВАШ_ТОКЕН",
  "tls": {
    "ca_file": ".tls/ca.crt"
  },
  "socks_http_proxy": {
    "address": "127.0.0.1",
    "socks5_port": 1080,
    "http_port": 8080
  },
  "tunnels": [
    {
      "type": "socks5",
      "address": "proxy.example.com",
      "port": 1080
    }
  ]
}
```

### Прямые туннели к серверу

Чтобы открыть пять прямых TLS-туннелей, задайте в клиентском `config.json` следующие поля.

```json
{
  "tunnels": null,
  "direct_tunnels": 5
}
```

Для всех пяти туннелей клиент использует один `server_address`, проверяет сертификат и передаёт серверу токен. Укажите `null` или опустите `tunnels`. Пустой массив `[]` считается заданным списком прокси и не пройдёт проверку конфига.

## Запуск

После запуска сервера проверьте структуру конфига и запустите клиент.

```bash
cd /home/username/multitunnel-client
./multitunnel-client -config config.json -check-config
./multitunnel-client -config config.json
```

`local proxies listening` показывает адреса локальных прокси. `tunnel registered` означает, что туннель прошёл TLS и сервер принял токен.

Клиент пишет журнал в консоль и в `logs/client.log` рядом с `config.json`. По умолчанию действует уровень `info`, ротация при 20 МиБ и хранение до пяти копий не дольше семи дней. Настройки находятся в блоке `logging`. [Пример конфига](../client/config.example.json)

Строка `local diagnostics listening` показывает путь к Unix-сокету для Desktop. По умолчанию клиент создаёт `multitunnel/client.sock` в `$XDG_RUNTIME_DIR`. Если переменная не задана, используется `multitunnel-<UID>/client.sock` во временном каталоге. Поле `diagnostics.socket` переопределяет путь. Для произвольного пути каталог сокета должен принадлежать пользователю клиента и иметь права `0700`.

```bash
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" http://localhost/v1/state
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" 'http://localhost/v1/logs?level=warn&limit=20'
```

Для запроса к удаленному серверу добавьте `side=server`. Серверную диагностику нужно включить в [конфиге сервера](RUN_SERVER.md).

```bash
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" 'http://localhost/v1/state?side=server'
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" 'http://localhost/v1/logs?side=server&level=warn&limit=20'
```

Проверки связи с удаленным сервером доступны через тот же сокет.

```bash
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" -X POST http://localhost/v1/quality/ping
curl --unix-socket "$XDG_RUNTIME_DIR/multitunnel/client.sock" -X POST 'http://localhost/v1/quality/speed?bytes=524288'
```

## Проверка трафика

После регистрации хотя бы одного туннеля можно проверить оба локальных прокси. В примерах используются порты SOCKS5 `1080` и HTTP `8080`. Подставьте значения своего `socks_http_proxy`, включая логин и пароль, если пароль задан.

```bash
curl --proxy socks5h://127.0.0.1:1080 https://example.com/
curl --proxy http://127.0.0.1:8080 https://example.com/
```

Нажмите `Ctrl+C`, чтобы завершить клиент.
