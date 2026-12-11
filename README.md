# MultiTunnel

MultiTunnel передаёт TCP-трафик приложений через один или несколько защищённых туннелей к вашему удалённому серверу. Он предназначен для приложений с поддержкой SOCKS5 или HTTP-прокси, 
когда нужен единый удалённый выход, управление доступом и возможность продолжать передачу при сбое одного из туннелей. Пример на схеме из пяти туннелей.

```mermaid
flowchart TD
    app["Приложение"] --> client["Клиент MultiTunnel<br/>Локальный SOCKS5 или HTTP"]
    client --> t1["Туннель 1"]
    client --> t2["Туннель 2"]
    client --> t3["Туннель 3"]
    client --> t4["Туннель 4"]
    client --> t5["Туннель 5"]
    t1 --> server["Удалённый сервер MultiTunnel"]
    t2 --> server
    t3 --> server
    t4 --> server
    t5 --> server
    server --> route{"Один выход на соединение"}
    route --> direct["Прямое соединение"]
    route --> proxy["Выходной прокси<br/>SOCKS5 или HTTP CONNECT"]
    direct --> destination["Назначение"]
    proxy --> destination

    classDef clientNode fill:#DBEAFE,stroke:#2563EB,color:#172554
    classDef serverNode fill:#DCFCE7,stroke:#15803D,color:#052E16
    class client clientNode
    class server serverNode
```

В режиме `proxy` сервер может перейти на прямое соединение, если все выходные прокси отказали и включён `allow_direct_fallback`.

- **Клиент** предоставляет локальные SOCKS5 и HTTP-прокси. При нескольких туннелях части одного TCP-потока могут передаваться параллельно. Когда соединения с сервером недоступны, клиент не перенаправляет трафик приложений в обход сервера.
- **Сервер** принимает туннели с проверкой токена внутри TLS. Он поддерживает прямой выход и смешанный пул SOCKS5 и HTTP CONNECT. Входящие соединения можно фильтровать по стране, IP и подсети до TLS, а исходящие — по домену, стране, IP и подсети.
- **Desktop** подключается к локальному клиенту. Он показывает состояние туннелей и серверную диагностику, читает журналы и запускает замеры задержки и скорости между клиентом и сервером.

## Быстрый запуск

1. Скачайте `multitunnel-server` и `multitunnel-client` для Linux x86‑64. На каждой машине положите соответствующий шаблон рядом с бинарником и назовите его `config.json`. [Релизы MultiTunnel](https://github.com/agtymc/org.agty.multitunnel/releases) · [Шаблон сервера](server/config.example.json) · [Шаблон клиента](client/config.example.json)
2. На удалённом сервере задайте `listen_address` и пути к TLS-сертификату и ключу. Сгенерируйте токен командой `./multitunnel-server -generate-token` и запишите его в оба конфига. [Настройка сервера и TLS](docs/RUN_SERVER.md)
3. На локальной машине задайте `server_address`, один или несколько входных прокси в `tunnels` и адрес с портами локальных прокси в `socks_http_proxy`. Для самоподписанного сертификата укажите файл доверия в `tls.ca_file`. [Настройка клиента](docs/RUN_CLIENT.md)

Сначала проверьте конфиг и запустите сервер в его каталоге.

```bash
./multitunnel-server -config=config.json -check-config
./multitunnel-server -config=config.json
```

Затем проверьте конфиг и запустите клиент в его каталоге.

```bash
./multitunnel-client -config=config.json -check-config
./multitunnel-client -config=config.json
```

Когда клиент напишет `tunnel registered`, укажите в приложении адрес и порт SOCKS5 или HTTP из `socks_http_proxy`. Команда ниже проверяет HTTP-прокси на порту из шаблона.

```bash
curl --proxy http://127.0.0.1:8080 https://example.com/
```

## Настройки и диагностика

- [Фильтрация и полный конфиг сервера](docs/RUN_SERVER.md) описывают входящие и исходящие правила, смешанный пул выходов и обновление GeoIP командой `-update-geo`.
- [Инструкция клиента](docs/RUN_CLIENT.md) описывает локальные прокси, настройку TLS и проверку трафика.
- [Инструкция Desktop](docs/RUN_DESKTOP.md) описывает запуск окна и просмотр метрик и журналов. Для данных удалённого сервера включите `diagnostics.enabled` в его конфиге.

## Сборка из исходников

Для сборки используйте Go 1.22.2 или новее. Команды выполняются из корня репозитория.

```bash
mkdir -p bin
go build -o bin/multitunnel-server ./server
go build -o bin/multitunnel-client ./client
```

Для сборки Desktop в Linux нужен компилятор C и системные графические библиотеки. [Шаблон Desktop](desktop/config.example.json)

```bash
go build -o bin/multitunnel-desktop ./desktop
```
