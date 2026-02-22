package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var clients = make(map[*websocket.Conn]bool)
var mutex sync.Mutex

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("API ONLINE"))
	})
	http.HandleFunc("/ws", handleWS)

	opts := mqtt.NewClientOptions()
	opts.AddBroker("tcp://192.168.1.121:1883")
	opts.SetClientID("go-api-server")

	mqttClient := mqtt.NewClient(opts)

	if token := mqttClient.Connect(); token.Wait() && token.Error() != nil {
		log.Fatal("Erro MQTT:", token.Error())
	}

	log.Println("✅ Conectado ao MQTT")

	mqttClient.Subscribe("DSP", 0, mqttHandler)
	mqttClient.Subscribe("sensor_temperatura_DS18B20", 0, mqttHandler)

	log.Println("🚀 API rodando em 0.0.0.0:8080")
	log.Fatal(http.ListenAndServe("0.0.0.0:8080", nil))
}

func handleWS(w http.ResponseWriter, r *http.Request) {

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Erro WebSocket:", err)
		return
	}

	mutex.Lock()
	clients[conn] = true
	mutex.Unlock()

	log.Println("📡 Cliente WebSocket conectado")

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			mutex.Lock()
			delete(clients, conn)
			mutex.Unlock()
			conn.Close()
			break
		}
	}
}

func mqttHandler(client mqtt.Client, msg mqtt.Message) {

	payload := map[string]interface{}{
		"topic":   msg.Topic(),
		"message": json.RawMessage(msg.Payload()),
	}

	data, _ := json.Marshal(payload)

	mutex.Lock()
	defer mutex.Unlock()

	for conn := range clients {
		err := conn.WriteMessage(websocket.TextMessage, data)
		if err != nil {
			conn.Close()
			delete(clients, conn)
		}
	}
}
