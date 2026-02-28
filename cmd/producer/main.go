package main

import (
	"log"
	"order-service/internal/kafka"
	"os"
	"strconv"
)

// генерируем 20 случайных заказов.
func main() {
	var num int
	if len(os.Args) < 2 {
		log.Println("Error: not enough args")
		return
	}
	num, err := strconv.Atoi(os.Args[1])
	if err != nil {
		log.Println("Cast error")
		return
	}
	if err := kafka.ProduceRandomOrders(num); err != nil {
		log.Println(err)
		return
	}
}
