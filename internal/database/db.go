package database

import (
	"database/sql"
	"log"

	"order-service/internal/model"
)

const (
	dbAddr = "postgres://postgres_user:postgres_password@localhost:5433/orders?sslmode=disable"
)

func New() (*sql.DB, error) {
	conn, err := sql.Open("pgx", dbAddr)
	if err != nil {
		log.Println("Cannot connect to db", err)
		return nil, err
	}
	return conn, nil
}

// GetOrder загружает полный заказ из БД по order_uid.
func GetOrder(db *sql.DB, orderUID string) (*model.Order, error) {
	order := &model.Order{
		OrderUID: orderUID,
		Delivery: model.Delivery{},
		Items:    []model.Item{},
	}

	err := db.QueryRow(
		"SELECT track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard FROM orders WHERE order_uid=$1",
		orderUID,
	).Scan(
		&order.TrackNumber, &order.Entry, &order.Locale,
		&order.InternalSignature, &order.CustomerID,
		&order.DeliveryService, &order.ShardKey, &order.SmID,
		&order.DateCreated, &order.OofShard,
	)
	if err != nil {
		return nil, err
	}

	err = db.QueryRow(
		"SELECT name, phone, zip, city, address, region, email FROM deliveries WHERE order_uid=$1",
		orderUID,
	).Scan(
		&order.Delivery.Name, &order.Delivery.Phone,
		&order.Delivery.Zip, &order.Delivery.City,
		&order.Delivery.Address, &order.Delivery.Region,
		&order.Delivery.Email,
	)
	if err != nil {
		return nil, err
	}

	err = db.QueryRow(
		"SELECT transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee FROM payments WHERE order_uid=$1",
		orderUID,
	).Scan(
		&order.Payment.Transaction, &order.Payment.RequestID,
		&order.Payment.Currency, &order.Payment.Provider,
		&order.Payment.Amount, &order.Payment.PaymentDT,
		&order.Payment.Bank, &order.Payment.DeliveryCost,
		&order.Payment.GoodsTotal, &order.Payment.CustomFee,
	)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(
		"SELECT chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status FROM items WHERE order_uid=$1",
		orderUID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		item := model.Item{}
		err := rows.Scan(
			&item.ChrtID, &item.TrackNumber, &item.Price,
			&item.Rid, &item.Name, &item.Sale, &item.Size,
			&item.TotalPrice, &item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			return nil, err
		}
		order.Items = append(order.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return order, nil
}

// GetAllOrders загружает все заказы из БД (для восстановления кэша).
func GetAllOrders(db *sql.DB) ([]*model.Order, error) {
	rows, err := db.Query("SELECT order_uid FROM orders")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []*model.Order
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		order, err := GetOrder(db, uid)
		if err != nil {
			log.Printf("Error loading order %s: %v", uid, err)
			continue
		}
		orders = append(orders, order)
	}
	return orders, rows.Err()
}
