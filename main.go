package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	_ "github.com/mattn/go-sqlite3"
)

var db *sql.DB

func iniciarDB() {
	var err error
	db, err = sql.Open("sqlite3", "./mensajes.db")
	if err != nil {
		panic("Error al abrir base de datos: " + err.Error())
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS mensajes (
			id       INTEGER PRIMARY KEY AUTOINCREMENT,
			usuario  TEXT,
			texto    TEXT,
			hora     TEXT
		)
	`)
	if err != nil {
		panic("Error al crear tabla: " + err.Error())
	}

	fmt.Println("Base de datos lista")
}

func guardarMensaje(msg Mensaje) {
	_, err := db.Exec(
		"INSERT INTO mensajes (usuario, texto, hora) VALUES (?, ?, ?)",
		msg.Usuario, msg.Texto, msg.Hora,
	)
	if err != nil {
		fmt.Println("Error al guardar mensaje:", err)
	}
}

func obtenerHistorial() []Mensaje {
	rows, err := db.Query(
		"SELECT usuario, texto, hora FROM mensajes ORDER BY id DESC LIMIT 50",
	)
	if err != nil {
		fmt.Println("Error al obtener historial:", err)
		return nil
	}
	defer rows.Close()

	var mensajes []Mensaje
	for rows.Next() {
		var m Mensaje
		rows.Scan(&m.Usuario, &m.Texto, &m.Hora)
		mensajes = append(mensajes, m)
	}
	return mensajes
}

type Mensaje struct {
	Usuario string `json:"usuario"`
	Texto   string `json:"texto"`
	Hora    string `json:"hora"`
}

type Cliente struct {
	conn    *websocket.Conn
	send    chan []byte
	usuario string
}

type Hub struct {
	clientes  map[*Cliente]bool
	broadcast chan []byte
	registrar chan *Cliente
	eliminar  chan *Cliente
}

func nuevoHub() *Hub {
	return &Hub{
		clientes:  make(map[*Cliente]bool),
		broadcast: make(chan []byte),
		registrar: make(chan *Cliente),
		eliminar:  make(chan *Cliente),
	}
}

func (h *Hub) correr() {
	for {
		select {
		case cliente := <-h.registrar:
			h.clientes[cliente] = true
			fmt.Printf("%s se conectó. Total: %d\n", cliente.usuario, len(h.clientes))

		case cliente := <-h.eliminar:
			delete(h.clientes, cliente)
			close(cliente.send)
			fmt.Printf("%s se desconectó. Total: %d\n", cliente.usuario, len(h.clientes))

		case mensaje := <-h.broadcast:
			for cliente := range h.clientes {
				cliente.send <- mensaje
			}
		}
	}
}

func (c *Cliente) leer(hub *Hub) {
	defer func() {
		hub.eliminar <- c
		c.conn.Close()
	}()

	for {
		_, datos, err := c.conn.ReadMessage()
		if err != nil {
			break
		}

		var msg Mensaje
		err = json.Unmarshal(datos, &msg)
		if err != nil {
			continue
		}

		msg.Hora = time.Now().Format("15:04")

		guardarMensaje(msg)

		fmt.Printf("[%s] %s: %s\n", msg.Hora, msg.Usuario, msg.Texto)

		salida, err := json.Marshal(msg)
		if err != nil {
			continue
		}

		hub.broadcast <- salida
	}
}

func (c *Cliente) escribir() {
	defer c.conn.Close()

	for mensaje := range c.send {
		err := c.conn.WriteMessage(websocket.TextMessage, mensaje)
		if err != nil {
			break
		}
	}
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func manejarConexion(hub *Hub, w http.ResponseWriter, r *http.Request) {
	usuario := r.URL.Query().Get("usuario")
	if usuario == "" {
		usuario = "Anonimo"
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("Error al conectar:", err)
		return
	}

	cliente := &Cliente{
		conn:    conn,
		send:    make(chan []byte, 256),
		usuario: usuario,
	}

	hub.registrar <- cliente

	historial := obtenerHistorial()
	for i := len(historial) - 1; i >= 0; i-- {
		datos, err := json.Marshal(historial[i])
		if err != nil {
			continue
		}
		cliente.send <- datos
	}

	go cliente.leer(hub)
	go cliente.escribir()
}

func main() {
	iniciarDB()

	hub := nuevoHub()
	go hub.correr()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		manejarConexion(hub, w, r)
	})

	fmt.Println("Servidor corriendo en puerto 8080")
	http.ListenAndServe(":8080", nil)
}
