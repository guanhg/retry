package retry

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/eapache/queue"
)

// MessageHandler 消息处理
//   - T 为消息类型
//   - Try 消息尝试处理,比如发送/消费/忽略/转发等
//   - Final 发生不可重试错误或超过可重试次数时的方案，表示如何处理消息和错误, 比如忽略/发送到死信队列/记录数据库等
type MessageHandler[T any] interface {
	Try(context.Context, T) error
	Final(context.Context, T, error)
}

//	messageHandler MessageHandler适配器
//
// 举例:
//
//	type example struct {
//		  Name string `json:"name"`
//		  ID   int    `json:"id"`
//	}
//
// retry := NewRetryHandler(
//
//	  NewMessageHandler(
//		  func(ctx context.Context, msg example) error {
//			 fmt.Println(msg)
//			 return NewRetryError("Retry", errors.New("happy"))
//		  }, // Try
//		  func(ctx context.Context, msg example) {
//			 // 忽略
//		  }, // Final
//	  ),
//	  WithStrategy(NewConstantBackoff(3, 100*time.Millisecond)),
//
// )
type messageHandler[T any] struct {
	try   func(context.Context, T) error
	final func(context.Context, T, error)
}

func NewMessageHandler[T any](
	try func(context.Context, T) error,
	final func(context.Context, T, error),
) MessageHandler[T] {
	return &messageHandler[T]{
		try:   try,
		final: final,
	}
}

func (t *messageHandler[T]) Try(ctx context.Context, msg T) error {
	return t.try(ctx, msg)
}

func (t *messageHandler[T]) Final(ctx context.Context, msg T, err error) {
	t.final(ctx, msg, err)
}

// ------------------------------ RetryHandler ------------------------------
// RetryHandler 消息重试处理器
// 功能说明:
//   - 使用本地缓存来存储可重试消息，并等待backoff时间再次执行Try操作
type RetryHandler[T any] struct {
	// 消息输入/输出/缓存
	input, output chan *retryItem[T]
	buffer        *queue.Queue

	closed int32

	opts    *Options
	handler MessageHandler[T]
}

func NewRetryHandler[T any](handler MessageHandler[T], opts ...Option) *RetryHandler[T] {
	options := NewOptions()
	for _, opt := range opts {
		opt(options)
	}

	rh := &RetryHandler[T]{
		input:   make(chan *retryItem[T], 100),
		output:  make(chan *retryItem[T], 100),
		buffer:  queue.New(),
		opts:    options,
		handler: handler,
	}

	go rh.cache()          // 启动缓存循环
	go rh.processMessage() // 启动消息处理循环
	return rh
}

// cache 缓存消息，实现一个没有长度限制的chan消息队列
// 说明:
//   - 通过关闭input通道可结束该协程，
//   - 关闭input通道后依然可通过output通道获取已缓存消息，直到所有已缓存消息清空后，协程才真正关闭
func (rh *RetryHandler[T]) cache() {
	var (
		input  = rh.input
		output chan *retryItem[T]
		next   *retryItem[T]
	)

	defer func() {
		close(rh.output)
	}()

	for input != nil || output != nil {
		select {
		case item, ok := <-input:
			if ok {
				rh.buffer.Add(item)
			} else {
				input = nil
			}
		case output <- next:
			rh.buffer.Remove()
		}

		if rh.buffer.Length() > 0 {
			output = rh.output
			next = rh.buffer.Peek().(*retryItem[T])
		} else {
			output = nil
			next = nil
		}
	}
}

// processMessage 循环处理异常消息
func (rh *RetryHandler[T]) processMessage() {
	retryItems := make([]*retryItem[T], 0)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case item, ok := <-rh.output: // 缓存批量数据
			if ok {
				retryItems = append(retryItems, item)
			}
		case <-ticker.C: // 定时批处理消息
			// 如果没有已缓存消息需处理且RetryHandler已关闭，则通过close(input)来结束cache协程
			if len(retryItems) == 0 && rh.Closed() {
				close(rh.input)
				return
			}
			now := time.Now()
			newItems := make([]*retryItem[T], 0, len(retryItems))

			for _, item := range retryItems {
				if now.After(item.nextTime) || now.Equal(item.nextTime) {
					if err := rh.retry(item.ctx, item.message, item.attempt); err != nil {
						// 发生不可重试错误或超过可重试次数, 调用终极方案
						rh.handler.Final(item.ctx, item.message, err)
					}
				} else {
					newItems = append(newItems, item)
				}
			}
			retryItems = newItems
		}
	}
}

// Close 关闭RetryHandler
// 说明:
//
//	关闭RetryHandler只是不处理新消息，但是已缓存的消息会继续处理，直到所有已缓存的消息处理完成，才会关闭cache协程和processMessage协程
func (rh *RetryHandler[T]) Close() {
	atomic.StoreInt32(&rh.closed, 1)
}

func (rh *RetryHandler[T]) Closed() bool {
	return rh.closed == 1
}

// Try 尝试操作消息
func (rh *RetryHandler[T]) Try(ctx context.Context, msg T) error {
	if rh.Closed() {
		return errors.New("retry handler closed")
	}
	return rh.retry(ctx, msg, 0)
}

// retry 重试消息
func (rh *RetryHandler[T]) retry(ctx context.Context, msg T, attempt int) error {
	if rh.handler == nil {
		return errors.New("message handler is nil")
	}

	pErr := rh.handler.Try(ctx, msg)
	if pErr != nil {
		if rh.opts.ShouldRetryFunc != nil {
			pErr = WrapErrorWithShould("retry", pErr, rh.opts.ShouldRetryFunc)
		}
		return rh.retryMessage(ctx, msg, pErr, attempt+1)
	}
	return nil
}

func (rh *RetryHandler[T]) retryMessage(ctx context.Context, msg T, err error, attempt int) error {
	if rh.opts.Strategy == nil || rh.opts.Strategy != nil && !rh.opts.Strategy.ShouldRetry(err, attempt) {
		return err
	}

	// 创建重试项
	item := &retryItem[T]{
		ctx:      ctx,
		message:  msg,
		attempt:  attempt,
		nextTime: time.Now().Add(rh.opts.Strategy.NextBackoff(attempt)),
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		rh.input <- item
	}

	return nil
}

type retryItem[T any] struct {
	ctx context.Context

	message  T
	attempt  int
	nextTime time.Time
}
