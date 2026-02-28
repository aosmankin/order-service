package kafka

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"sync"
	"time"

	"order-service/internal/cache"
	"order-service/internal/model"

	"github.com/IBM/sarama"
)

var (
	kafkaAddr = "localhost:9092"
	groupID   = "order-group"
	topicName = "order_topic"
)

type Consumer struct {
	ready chan bool
	db    *sql.DB
	cache *cache.InMemoryCache
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	close(c.ready)
	return nil
}
func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		order := &model.Order{}
		err := json.Unmarshal(msg.Value, order)
		if err != nil {
			log.Println("cannot unmarshal json", err)
			continue
		}
		err = saveOrder(sess.Context(), c.db, order)
		if err != nil {
			log.Println("cannot save order", err)
			continue
		}
		// сохраняем в кэш
		c.cache.Set(order.OrderUID, order)
		sess.MarkMessage(msg, "")
	}
	return nil
}

func Consume(ctx context.Context, db *sql.DB, c *cache.InMemoryCache) error {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer := Consumer{
		ready: make(chan bool),
		db:    db,
		cache: c,
	}

	client, err := sarama.NewConsumerGroup([]string{kafkaAddr}, groupID, config)
	if err != nil {
		log.Println(err)
		return err
	}
	defer client.Close()

	wg := &sync.WaitGroup{}
	wg.Add(1)

	go func() {
		defer wg.Done()

		for {
			if err := client.Consume(ctx, []string{topicName}, &consumer); err != nil {
				log.Println("error from consumer", err)
				time.Sleep(time.Second)
			}
			consumer.ready = make(chan bool) // ? под  вопросом

			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}()
	<-consumer.ready
	<-ctx.Done()
	wg.Wait()
	return nil
}

func saveOrder(ctx context.Context, db *sql.DB, order *model.Order) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO orders (
			order_uid, track_number, entry, locale, internal_signature,
			customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10, $11
		) ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID,
		order.TrackNumber,
		order.Entry,
		order.Locale,
		order.InternalSignature,
		order.CustomerID,
		order.DeliveryService,
		order.ShardKey,
		order.SmID,
		order.DateCreated,
		order.OofShard,
	)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO deliveries (
			order_uid, name, phone, zip, city, address, region, email
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8
		) ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID,
		order.Delivery.Name,
		order.Delivery.Phone,
		order.Delivery.Zip,
		order.Delivery.City,
		order.Delivery.Address,
		order.Delivery.Region,
		order.Delivery.Email,
	)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO payments (
			order_uid, transaction, request_id, currency, provider, amount, payment_dt,
			bank, delivery_cost, goods_total, custom_fee
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7,
			$8, $9, $10, $11
		) ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID,
		order.Payment.Transaction,
		order.Payment.RequestID,
		order.Payment.Currency,
		order.Payment.Provider,
		order.Payment.Amount,
		order.Payment.PaymentDT,
		order.Payment.Bank,
		order.Payment.DeliveryCost,
		order.Payment.GoodsTotal,
		order.Payment.CustomFee,
	)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	for _, item := range order.Items {
		_, err = tx.ExecContext(
			ctx,
			`INSERT INTO items (
				order_uid, chrt_id, track_number, price, rid, name,
				sale, size, total_price, nm_id, brand, status
			) VALUES (
				$1, $2, $3, $4, $5, $6,
				$7, $8, $9, $10, $11, $12
			) ON CONFLICT (order_uid, chrt_id) DO NOTHING`,
			order.OrderUID,
			item.ChrtID,
			item.TrackNumber,
			item.Price,
			item.Rid,
			item.Name,
			item.Sale,
			item.Size,
			item.TotalPrice,
			item.NmID,
			item.Brand,
			item.Status,
		)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	return tx.Commit()
}
