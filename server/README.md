# MQTT Server

Go で動く MQTT クライアントサービスです。localhost の MQTT ブローカーへ接続し、60 秒おきに `ON` / `OFF` を publish しながら、クライアントから送られる値と状態を SQLite に保存します。

## 起動

```bash
go mod tidy
go run .
```

デフォルトでは `tcp://localhost:1883` に接続します。

## 環境変数

| 変数 | デフォルト | 内容 |
| --- | --- | --- |
| `MQTT_BROKER` | `tcp://localhost:1883` | MQTT ブローカー |
| `MQTT_CLIENT_ID` | 自動生成 | MQTT client ID |
| `MQTT_PUBLISH_TOPIC` | `server/status` | `ON` / `OFF` を送る topic |
| `MQTT_SUBSCRIBE_TOPIC` | `client/telemetry` | 値と状態を受ける topic |
| `MQTT_PUBLISH_INTERVAL` | `60s` | publish 間隔 |
| `SQLITE_PATH` | `mqtt_messages.db` | SQLite DB ファイル |

## Subscribe する payload

JSON:

```json
{"value": 12.34, "status": "ON"}
```

簡易形式:

```text
12.34,ON
```

受信したデータは `telemetry` テーブルに保存されます。
