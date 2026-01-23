package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

type example struct {
	Name string `json:"name"`
	ID   int    `json:"id"`
}

type redisItem struct {
	key   string
	value interface{}
}

func TestRetryMessage(t *testing.T) {
	var messages = []example{{Name: "a", ID: 1}, {Name: "b", ID: 2}, {Name: "c", ID: 3}}

	t.Run("example", func(t *testing.T) {
		retry := NewRetryHandler(
			context.Background(),
			NewAdapter(
				func(ctx context.Context, msg example) error {
					logrus.Info(msg)
					return NewRetryError("Retry", errors.New("happy"))
				}, // try
				func(ctx context.Context, msg example) {
					logrus.Info("MessageIgnore: ", msg)
				}, // final
			),
			WithStrategy(NewConstantBackoff(3, 100*time.Millisecond)),
		)

		for _, msg := range messages {
			retry.Try(context.Background(), msg)
		}
	})
	/*
		t.Run("kafka", func(t *testing.T) {
			// 需要先创建producer
			var producer sarama.SyncProducer

			// 定义哪些错误可以重试，默认所有
			ProducerShouldRetry := func(error) bool {
				return true
			}

			retry := NewRetryHandler(
				context.Background(),
				NewAdapter(
					func(ctx context.Context, msg *sarama.ProducerMessage) error {
						part, offset, err := producer.SendMessage(msg)
						if err != nil {
							logrus.Errorf("error: %v, kafka: partition %d, offset %d ", err, part, offset)
							return err
						}
						logrus.Infof("success: %v", msg)
						return nil
					}, // try
					func(ctx context.Context, msg *sarama.ProducerMessage) {
						// 忽略/发送死信队列/存储数据库等
					}, // final
				),
				WithStrategy(NewConstantBackoff(3, 100*time.Millisecond)),
				WithShouldRetryFunc(ProducerShouldRetry),
			)

			for _, msg := range messages {
				m, _ := json.Marshal(msg)
				retry.Try(context.Background(), &sarama.ProducerMessage{
					Topic: "retry",
					Value: sarama.ByteEncoder(m),
				})
			}
		})
	*/
	/*
		t.Run("redis", func(t *testing.T) {
			// 需要先创建redis客户端
			var rds redis.Client = *redis.NewClient(&redis.Options{
				Addr: "localhost:6380", // error: connect
			})
			// 定义哪些错误可以重试，默认所有
			ProducerShouldRetry := func(error) bool {
				return true
			}

			retry := NewRetryHandler(
				context.Background(),
				NewAdapter(
					func(ctx context.Context, msg *redisItem) error {
						err := rds.Set(ctx, msg.key, msg.value, time.Minute).Err()
						if err != nil {
							logrus.Errorf("error: %v, message: %v ", err, msg)
							return WrapErrorWithShould("redis", err, ProducerShouldRetry)
						}
						logrus.Infof("success: %v", msg)
						return nil
					}, // try
					func(ctx context.Context, msg *redisItem) {
						// 忽略/发送死信队列/存储数据库等
						logrus.Infof("Ignore: %v", msg)
					}, // final
				),
				WithStrategy(NewNoneRetry()),
			)
			for _, msg := range messages {
				retry.Try(context.Background(), &redisItem{
					key:   msg.Name,
					value: msg.ID,
				})
			}
		})
	*/
	select {}
}
