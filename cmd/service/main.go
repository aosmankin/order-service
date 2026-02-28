package main

import (
	"context"
	"html/template"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"order-service/internal/cache"
	"order-service/internal/database"
	"order-service/internal/handlers"
	"order-service/internal/kafka"
)

const (
	httpPort = ":8081"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// создали пул соединений с БД
	db, err := database.New()
	if err != nil {
		log.Println("Cannot connect to db", err)
		return
	}
	defer db.Close()

	// создаём кэш и восстанавливаем данные из БД
	orderCache := cache.NewInMemoryCache()
	orders, err := database.GetAllOrders(db)
	if err != nil {
		log.Println("Warning: cannot load orders from DB into cache:", err)
	} else {
		for _, order := range orders {
			orderCache.Set(order.OrderUID, order)
		}
		log.Printf("Cache restored: %d orders loaded from DB", len(orders))
	}

	handler := &handlers.Handler{
		DB:    db,
		Cache: orderCache,
		Tmpl:  template.Must(template.ParseFiles("web/templates/order.html", "web/templates/not_found.html")),
	}
	// запускаем консюмер
	go func() {
		if err := kafka.Consume(ctx, db, orderCache); err != nil {
			log.Println("Kafka consumer stopped:", err)
		}
	}()

	// в случае прерывания завершаем контекст
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		cancel()
	}()
	router := http.NewServeMux()
	router.HandleFunc("/", handler.HomePage)
	router.HandleFunc("/order/{order_uid}", handler.GetOrders)
	log.Println("Server is started on", httpPort)
	if err := http.ListenAndServe(httpPort, router); err != nil {
		log.Println("Error starting server:", err)
	}

}
