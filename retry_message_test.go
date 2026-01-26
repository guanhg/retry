package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

type example struct {
	Name   string        `json:"name"`
	ID     int           `json:"id"`
	Expire time.Duration `json:"expire"`
}

func TestRetryMessage(t *testing.T) {
	var messages = []example{{Name: "a", ID: 1}, {Name: "b", ID: 2}, {Name: "c", ID: 3}}

	t.Run("example", func(t *testing.T) {
		retry := NewRetryHandler(
			NewMessageHandler(
				func(ctx context.Context, msg example) error {
					logrus.Info(msg)
					time.Sleep(200 * time.Millisecond) // 模拟消息处理时间
					return NewRetryError("Retry", errors.New("something happened"))
				}, // try
				func(ctx context.Context, msg example, err error) {
					logrus.Errorf("error: %v, message: %v", err, msg)
				}, // final
			),
			WithStrategy(NewConstantBackoff(3, 100*time.Millisecond)),
			WithShouldRetryFunc(func(err error) bool {
				return true
			}),
		)

		var ctx context.Context = context.Background()
		for _, msg := range messages {
			if msg.ID == 1 { // 消息重试3次

			}
			if msg.ID == 2 { // 重试2次后因context超时停止
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 300*time.Millisecond)
				defer cancel()
			}
			if msg.ID == 3 { // 关闭handler，消息不再可用
				retry.Close()
			}
			if err := retry.Try(ctx, msg); err != nil {
				logrus.Errorf("error: %v, message: %v", err, msg)
			}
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
				NewMessageHandler(
					func(ctx context.Context, msg *sarama.ProducerMessage) error {
						part, offset, err := producer.SendMessage(msg)
						if err != nil {
							logrus.Errorf("error: %v, kafka: partition %d, offset %d ", err, part, offset)
							return err
						}
						logrus.Infof("success: %v", msg)
						return nil
					}, // try
					func(ctx context.Context, msg *sarama.ProducerMessage, err error) {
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
				Addr: "localhost:6380", // error: connect refused
			})
			// 定义哪些错误可以重试，默认所有
			ProducerShouldRetry := func(error) bool {
				return true
			}

			retry := NewRetryHandler(
				NewMessageHandler(
					func(ctx context.Context, msg example) error {
						err := rds.Set(msg.Name, msg.ID, msg.Expire).Err()
						if err != nil {
							logrus.Errorf("error: %v, message: %v ", err, msg)
							return WrapErrorWithShould("redis", err, ProducerShouldRetry)
						}
						logrus.Infof("success: %v", msg)
						return nil
					}, // try
					func(ctx context.Context, msg example, err error) {
						// 忽略/发送死信队列/存储数据库等
						logrus.Errorf("error: %v, message: %v ", err, msg)
					}, // final
				),
				WithStrategy(NewNoneRetry()),
			)
			for _, msg := range messages {
				retry.Try(context.Background(), msg)
			}
		})
	*/
	time.Sleep(3 * time.Second)
}
