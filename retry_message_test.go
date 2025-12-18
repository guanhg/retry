package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
)

type DummyMessageHandler[T any] struct {
}

func NewDummyMessageHandler[T any]() *DummyMessageHandler[T] {
	return &DummyMessageHandler[T]{}
}

func (m *DummyMessageHandler[T]) Try(ctx context.Context, msg T) error {
	logrus.Info(msg)
	return NewRetryError("Retry", errors.New("happy"))
}

func (m *DummyMessageHandler[T]) Final(ctx context.Context, msg T) {
	// 直接忽略
	logrus.Info("MessageIgnore: ", msg)
}

// ----------------- kafka ------------------------
// 错误是否可重试
func ProducerShouldRetry(err error) bool {
	return true
}

// 可重试消息
type ProducerRetry[T any] struct {
	Producer sarama.SyncProducer
}

func (p *ProducerRetry[T]) Try(ctx context.Context, msg T) error {
	// 类型断言，确保msg是*sarama.ProducerMessage类型
	producerMsg, ok := any(msg).(*sarama.ProducerMessage)
	if !ok {
		return errors.New("message is not of type *sarama.ProducerMessage")
	}

	part, offset, err := p.Producer.SendMessage(producerMsg)
	if err != nil {
		logrus.Errorf("kafka producer: partition %d, offset %d ", part, offset)
		return WrapErrorWithShould("kafka producer", err, ProducerShouldRetry)
	}
	return nil
}

func (p *ProducerRetry[T]) Final(ctx context.Context, msg T) {
	// 直接忽略
	// 也可发送到死信队列
}

func TestRetryMessage(t *testing.T) {
	var messages = []string{"test1", "test2", "test3"}

	retry := NewRetryHandler(
		context.Background(),
		NewDummyMessageHandler[string](),
		WithStrategy(NewConstantBackoff(3, 100*time.Millisecond)),
	)

	_ = NewRetryHandler(
		context.Background(),
		&ProducerRetry[*sarama.ProducerMessage]{},
	)

	for _, msg := range messages {
		retry.Try(context.TODO(), msg)
	}

	select {}
}
