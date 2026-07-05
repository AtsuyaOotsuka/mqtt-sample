# MQTT Client

Go で動く MQTT 端末エミュレータです。localhost の MQTT ブローカーへ接続し、サーバ側の `server/status` から届く `ON` / `OFF` を SQLite に保存します。保存済みの現在状態とランダムな値を、10 秒おきに `client/telemetry` へ JSON で publish します。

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
| `MQTT_PUBLISH_TOPIC` | `client/telemetry` | 値と状態を送る topic |
| `MQTT_SUBSCRIBE_TOPIC` | `server/status` | `ON` / `OFF` を受ける topic |
| `MQTT_PUBLISH_INTERVAL` | `10s` | publish 間隔 |
| `SQLITE_PATH` | `mqtt_client_status.db` | SQLite DB ファイル |

## Publish する payload

```json
{"value":12.34,"status":"ON"}
```

`value` は 0 以上 100 未満のランダムな値です。`status` は最後に受信した `server/status` の状態です。まだ受信していない場合は `OFF` を送信します。

## SQLite

受信した状態は `status_history` テーブルに保存されます。
