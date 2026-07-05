package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	_ "modernc.org/sqlite"
)

type config struct {
	Broker          string
	ClientID        string
	PublishTopic    string
	SubscribeTopic  string
	DBPath          string
	PublishInterval time.Duration
}

type telemetryMessage struct {
	Value  float64 `json:"value"`
	Status string  `json:"status"`
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	db, err := openDB(cfg.DBPath)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := connectMQTT(cfg, db)
	if err != nil {
		log.Fatalf("connect mqtt: %v", err)
	}
	defer client.Disconnect(250)

	log.Printf("mqtt client emulator started broker=%s publish_topic=%s subscribe_topic=%s db=%s", cfg.Broker, cfg.PublishTopic, cfg.SubscribeTopic, cfg.DBPath)
	runPublisher(ctx, client, db, cfg.PublishTopic, cfg.PublishInterval)

	<-ctx.Done()
	log.Println("shutdown requested")
}

func loadConfig() (config, error) {
	interval, err := time.ParseDuration(env("MQTT_PUBLISH_INTERVAL", "10s"))
	if err != nil {
		return config{}, fmt.Errorf("MQTT_PUBLISH_INTERVAL: %w", err)
	}
	if interval <= 0 {
		return config{}, errors.New("MQTT_PUBLISH_INTERVAL must be positive")
	}

	cfg := config{
		Broker:          env("MQTT_BROKER", "tcp://localhost:1883"),
		ClientID:        env("MQTT_CLIENT_ID", fmt.Sprintf("mqtt-client-%d", time.Now().UnixNano())),
		PublishTopic:    env("MQTT_PUBLISH_TOPIC", "client/telemetry"),
		SubscribeTopic:  env("MQTT_SUBSCRIBE_TOPIC", "server/status"),
		DBPath:          env("SQLITE_PATH", "mqtt_client_status.db"),
		PublishInterval: interval,
	}
	if _, err := url.ParseRequestURI(cfg.Broker); err != nil {
		return config{}, fmt.Errorf("MQTT_BROKER: %w", err)
	}
	if cfg.PublishTopic == "" || cfg.SubscribeTopic == "" {
		return config{}, errors.New("MQTT topics must not be empty")
	}
	return cfg, nil
}

func env(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func openDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(`
CREATE TABLE IF NOT EXISTS status_history (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	status TEXT NOT NULL CHECK(status IN ('ON', 'OFF')),
	topic TEXT NOT NULL,
	received_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
`); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func connectMQTT(cfg config, db *sql.DB) (mqtt.Client, error) {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(cfg.Broker)
	opts.SetClientID(cfg.ClientID)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(5 * time.Second)
	opts.SetOnConnectHandler(func(client mqtt.Client) {
		token := client.Subscribe(cfg.SubscribeTopic, 1, handleStatusMessage(db))
		if token.Wait() && token.Error() != nil {
			log.Printf("subscribe failed topic=%s err=%v", cfg.SubscribeTopic, token.Error())
			return
		}
		log.Printf("subscribed topic=%s", cfg.SubscribeTopic)
	})
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		log.Printf("mqtt connection lost: %v", err)
	})

	client := mqtt.NewClient(opts)
	token := client.Connect()
	if token.Wait() && token.Error() != nil {
		return nil, token.Error()
	}
	return client, nil
}

func handleStatusMessage(db *sql.DB) mqtt.MessageHandler {
	return func(_ mqtt.Client, msg mqtt.Message) {
		status, err := parseStatus(msg.Payload())
		if err != nil {
			log.Printf("invalid status topic=%s payload=%q err=%v", msg.Topic(), string(msg.Payload()), err)
			return
		}

		if _, err := db.Exec(
			`INSERT INTO status_history (status, topic) VALUES (?, ?)`,
			status,
			msg.Topic(),
		); err != nil {
			log.Printf("insert status failed: %v", err)
			return
		}
		log.Printf("saved status topic=%s status=%s", msg.Topic(), status)
	}
}

func parseStatus(raw []byte) (string, error) {
	status := strings.ToUpper(strings.TrimSpace(string(raw)))
	if status != "ON" && status != "OFF" {
		return "", errors.New("status must be ON or OFF")
	}
	return status, nil
}

func currentStatus(db *sql.DB) (string, error) {
	var status string
	err := db.QueryRow(`SELECT status FROM status_history ORDER BY id DESC LIMIT 1`).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "OFF", nil
	}
	if err != nil {
		return "", err
	}
	return status, nil
}

func runPublisher(ctx context.Context, client mqtt.Client, db *sql.DB, topic string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		publishTelemetry(client, db, topic)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				publishTelemetry(client, db, topic)
			}
		}
	}()
}

func publishTelemetry(client mqtt.Client, db *sql.DB, topic string) {
	status, err := currentStatus(db)
	if err != nil {
		log.Printf("load current status failed: %v", err)
		return
	}

	payload, err := makeTelemetryPayload(status)
	if err != nil {
		log.Printf("build telemetry failed: %v", err)
		return
	}

	token := client.Publish(topic, 1, false, payload)
	if !token.WaitTimeout(10 * time.Second) {
		log.Printf("publish timed out topic=%s", topic)
		return
	}
	if token.Error() != nil {
		log.Printf("publish failed topic=%s err=%v", topic, token.Error())
		return
	}
	log.Printf("published topic=%s payload=%s", topic, string(payload))
}

func makeTelemetryPayload(status string) ([]byte, error) {
	status, err := parseStatus([]byte(status))
	if err != nil {
		return nil, err
	}

	return json.Marshal(telemetryMessage{
		Value:  rand.Float64() * 100,
		Status: status,
	})
}
