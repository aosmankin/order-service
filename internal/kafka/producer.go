package kafka

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"time"

	"order-service/internal/model"

	"github.com/IBM/sarama"
)

var (
	names    = []string{"Иван", "Алексей", "Мария", "Екатерина", "Дмитрий", "Анна", "Сергей", "Ольга", "Павел", "Наталья"}
	surnames = []string{"Иванов", "Петров", "Сидоров", "Смирнов", "Кузнецов", "Попов", "Васильев", "Морозов", "Новиков", "Федоров"}
	cities   = []string{"Москва", "Санкт-Петербург", "Новосибирск", "Екатеринбург", "Казань", "Нижний Новгород", "Красноярск", "Челябинск", "Самара", "Ростов-на-Дону"}
	regions  = []string{"Московская область", "Ленинградская область", "Новосибирская область", "Свердловская область", "Республика Татарстан", "Нижегородская область", "Краснодарский край", "Республика Башкортостан", "Пермский край", "Воронежская область"}
	items    = []string{"Футболка", "Джинсы", "Кроссовки", "Куртка", "Рубашка", "Платье", "Шапка", "Ноутбук", "Смартфон", "Наушники"}
	brands   = []string{"WB", "Nike", "Adidas", "Zara", "Samsung", "Apple", "Xiaomi", "Sony", "LC Waikiki", "Reebok"}
	sizes    = []string{"XS", "S", "M", "L", "XL", "XXL"}
)

// ProduceRandomOrders генерирует count случайных заказов
func ProduceRandomOrders(count int) error {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer([]string{kafkaAddr}, config)
	if err != nil {
		return fmt.Errorf("failed to create producer: %w", err)
	}
	defer producer.Close()

	rand.Seed(time.Now().UnixNano())

	for i := 1; i <= count; i++ {
		order := generateRandomOrder(i)

		payload, err := json.Marshal(order)
		if err != nil {
			return fmt.Errorf("failed to marshal order %d: %w", i, err)
		}

		msg := &sarama.ProducerMessage{
			Topic: topicName,
			Key:   sarama.StringEncoder(order.OrderUID),
			Value: sarama.ByteEncoder(payload),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			return fmt.Errorf("failed to send order %d: %w", i, err)
		}

		fmt.Printf("Order %s sent successfully. Partition: %d, Offset: %d\n",
			order.OrderUID, partition, offset)
	}

	fmt.Printf("Successfully produced %d random orders\n", count)
	return nil
}

// generateRandomOrder создает случайный заказ
func generateRandomOrder(id int) model.Order {
	// Случайное количество товаров (от 1 до 5)
	itemCount := rand.Intn(5) + 1
	orderItems := make([]model.Item, itemCount)

	// Создаем товары
	for j := 0; j < itemCount; j++ {
		price := rand.Intn(10000) + 100 // от 100 до 10100
		quantity := rand.Intn(5) + 1    // от 1 до 5

		orderItems[j] = model.Item{
			ChrtID:      100000 + id*10 + j,
			TrackNumber: fmt.Sprintf("TRACK-%06d", id*100+j),
			Price:       price,
			Rid:         fmt.Sprintf("rid-%d-%d", id, j),
			Name:        items[rand.Intn(len(items))],
			Sale:        rand.Intn(30), // скидка 0-30%
			Size:        sizes[rand.Intn(len(sizes))],
			TotalPrice:  price * quantity,
			NmID:        500000 + id*10 + j,
			Brand:       brands[rand.Intn(len(brands))],
			Status:      rand.Intn(215) + 1, // 1-215
		}
	}

	// Общая сумма товаров
	var goodsTotal int
	for _, item := range orderItems {
		goodsTotal += item.TotalPrice
	}

	// Случайные данные для доставки
	nameIdx := rand.Intn(len(names))
	surnameIdx := rand.Intn(len(surnames))
	cityIdx := rand.Intn(len(cities))
	regionIdx := rand.Intn(len(regions))

	// Случайная дата (в пределах последних 30 дней)
	daysAgo := rand.Intn(30)
	dateCreated := time.Now().AddDate(0, 0, -daysAgo).UTC().Format(time.RFC3339)

	// Случайное время платежа (может отличаться от даты создания)
	paymentDaysAgo := rand.Intn(30)
	paymentDT := time.Now().AddDate(0, 0, -paymentDaysAgo).Unix()

	// Валюта (с небольшой вероятностью другая валюта)
	currencies := []string{"RUB", "USD", "EUR"}
	currency := currencies[0] // по умолчанию RUB
	if rand.Float32() < 0.1 { // 10% шанс на другую валюту
		currency = currencies[rand.Intn(len(currencies))]
	}

	return model.Order{
		OrderUID:    fmt.Sprintf("order-%d", id), // Исправлено: порядковый номер
		TrackNumber: fmt.Sprintf("WBIL-%06d", id),
		Entry:       "WBIL",
		Locale:      []string{"ru", "en", "kz"}[rand.Intn(3)],
		CustomerID:  fmt.Sprintf("cust-%d", 1000+id),
		DateCreated: dateCreated,
		Delivery: model.Delivery{
			Name:    fmt.Sprintf("%s %s", names[nameIdx], surnames[surnameIdx]),
			Phone:   fmt.Sprintf("+7%09d", rand.Intn(1000000000)),
			City:    cities[cityIdx],
			Address: fmt.Sprintf("ул. %s, д. %d", randomString(10), rand.Intn(100)+1),
			Region:  regions[regionIdx],
			Email: fmt.Sprintf("%s.%s@example.com",
				names[nameIdx], surnames[surnameIdx]),
			Zip: fmt.Sprintf("%06d", rand.Intn(1000000)),
		},
		Payment: model.Payment{
			Transaction:  fmt.Sprintf("trx-%d-%s", id, randomString(6)),
			Currency:     currency,
			Provider:     []string{"wbpay", "sberpay", "yandexpay", "tinkoff"}[rand.Intn(4)],
			Amount:       goodsTotal + 100 + rand.Intn(500), // товары + доставка + случайная доп. сумма
			PaymentDT:    paymentDT,
			Bank:         []string{"Sber", "Tinkoff", "Alfa", "VTB", "Raiffeisen"}[rand.Intn(5)],
			DeliveryCost: 100 + rand.Intn(200), // 100-300
			GoodsTotal:   goodsTotal,
			CustomFee:    rand.Intn(50), // 0-50
		},
		Items: orderItems,
	}
}

// randomString генерирует случайную строку указанной длины
func randomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	result := make([]byte, length)
	for i := range result {
		result[i] = charset[rand.Intn(len(charset))]
	}
	return string(result)
}

// Удобная функция для генерации 20 заказов
func Produce20RandomOrders() error {
	return ProduceRandomOrders(20)
}
