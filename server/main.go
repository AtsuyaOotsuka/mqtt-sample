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
	"strconv"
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

type inboundMessage struct {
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

	log.Printf("mqtt service started broker=%s publish_topic=%s subscribe_topic=%s db=%s", cfg.Broker, cfg.PublishTopic, cfg.SubscribeTopic, cfg.DBPath)
	runPublisher(ctx, client, cfg.PublishTopic, cfg.PublishInterval)

	<-ctx.Done()
	log.Println("shutdown requested")
}

func loadConfig() (config, error) {
	interval, err := time.ParseDuration(env("MQTT_PUBLISH_INTERVAL", "60s"))
	if err != nil {
		return config{}, fmt.Errorf("MQTT_PUBLISH_INTERVAL: %w", err)
	}
	if interval <= 0 {
		return config{}, errors.New("MQTT_PUBLISH_INTERVAL must be positive")
	}

	cfg := config{
		Broker:          env("MQTT_BROKER", "tcp://localhost:1883"),
		ClientID:        env("MQTT_CLIENT_ID", fmt.Sprintf("mqtt-server-%d", time.Now().UnixNano())),
		PublishTopic:    env("MQTT_PUBLISH_TOPIC", "server/status"),
		SubscribeTopic:  env("MQTT_SUBSCRIBE_TOPIC", "client/telemetry"),
		DBPath:          env("SQLITE_PATH", "mqtt_messages.db"),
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
CREATE TABLE IF NOT EXISTS telemetry (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	value REAL NOT NULL,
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
		token := client.Subscribe(cfg.SubscribeTopic, 1, handleMessage(db))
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

func handleMessage(db *sql.DB) mqtt.MessageHandler {
	return func(_ mqtt.Client, msg mqtt.Message) {
		payload, err := parseInbound(msg.Payload())
		if err != nil {
			log.Printf("invalid message topic=%s payload=%q err=%v", msg.Topic(), string(msg.Payload()), err)
			return
		}

		if _, err := db.Exec(
			`INSERT INTO telemetry (value, status, topic) VALUES (?, ?, ?)`,
			payload.Value,
			payload.Status,
			msg.Topic(),
		); err != nil {
			log.Printf("insert telemetry failed: %v", err)
			return
		}
		log.Printf("saved telemetry topic=%s value=%v status=%s", msg.Topic(), payload.Value, payload.Status)
	}
}

func parseInbound(raw []byte) (inboundMessage, error) {
	var msg inboundMessage
	if err := json.Unmarshal(raw, &msg); err == nil {
		return normalizeInbound(msg)
	}

	parts := strings.FieldsFunc(string(raw), func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	})
	if len(parts) != 2 {
		return inboundMessage{}, errors.New("expected JSON {value,status} or '<value>,<status>'")
	}
	value, err := strconv.ParseFloat(parts[0], 64)
	if err != nil {
		return inboundMessage{}, fmt.Errorf("value: %w", err)
	}
	return normalizeInbound(inboundMessage{Value: value, Status: parts[1]})
}

func normalizeInbound(msg inboundMessage) (inboundMessage, error) {
	msg.Status = strings.ToUpper(strings.TrimSpace(msg.Status))
	if msg.Status != "ON" && msg.Status != "OFF" {
		return inboundMessage{}, errors.New("status must be ON or OFF")
	}
	return msg, nil
}

func runPublisher(ctx context.Context, client mqtt.Client, topic string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		publishStatus(client, topic)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				publishStatus(client, topic)
			}
		}
	}()
}

func publishStatus(client mqtt.Client, topic string) {
	status := "OFF"
	if rand.IntN(2) == 1 {
		status = "ON"
	}

	token := client.Publish(topic, 1, false, status)
	if !token.WaitTimeout(10 * time.Second) {
		log.Printf("publish timed out topic=%s", topic)
		return
	}
	if token.Error() != nil {
		log.Printf("publish failed topic=%s err=%v", topic, token.Error())
		return
	}
	log.Printf("published topic=%s status=%s", topic, status)
}
