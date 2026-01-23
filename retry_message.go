package retry

import (
	"context"
	"errors"
	"time"

	"github.com/eapache/queue"
)

// MessageHandler 消息处理
//   - T 为消息类型
//   - Try 消息尝试处理,比如发送/消费/忽略/转发等
//   - Final 发生不可重试错误或超过可重试次数时的方案, 比如忽略/发送到死信队列/记录数据库等
type MessageHandler[T any] interface {
	Try(context.Context, T) error
	Final(context.Context, T)
}

//	Adapter MessageHandler适配器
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
//	  context.Background(),
//	  NewAdapter(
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
type Adapter[T any] struct {
	try   func(context.Context, T) error
	final func(context.Context, T)
}

func NewAdapter[T any](try func(context.Context, T) error, final func(context.Context, T)) MessageHandler[T] {
	return &Adapter[T]{
		try:   try,
		final: final,
	}
}

func (t *Adapter[T]) Try(ctx context.Context, msg T) error {
	return t.try(ctx, msg)
}

func (t *Adapter[T]) Final(ctx context.Context, msg T) {
	t.final(ctx, msg)
}

// ------------------------------ RetryHandler ------------------------------
// RetryHandler 消息重试处理器
// 功能说明:
//
//	使用本地缓存来存储可重试消息，并等待backoff时间再次执行Try操作
type RetryHandler[T any] struct {
	// 消息输入/输出/缓存
	input, output chan *retryItem[T]
	length        chan int
	buffer        *queue.Queue

	opts    *Options
	handler MessageHandler[T]
}

func NewRetryHandler[T any](ctx context.Context, handler MessageHandler[T], opts ...Option) *RetryHandler[T] {
	options := NewOptions()
	for _, opt := range opts {
		opt(options)
	}

	rh := &RetryHandler[T]{
		input:   make(chan *retryItem[T], 100),
		output:  make(chan *retryItem[T], 100),
		length:  make(chan int, 1),
		buffer:  queue.New(),
		opts:    options,
		handler: handler,
	}

	go rh.cache(ctx)          // 启动缓存循环
	go rh.processMessage(ctx) // 启动消息处理循环
	return rh
}

// cache 缓存消息
func (rh *RetryHandler[T]) cache(ctx context.Context) {
	var (
		input  = rh.input
		output chan *retryItem[T]
		next   *retryItem[T]
	)

	defer func() {
		close(rh.output)
		close(rh.length)
	}()

	for input != nil || output != nil {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-input:
			if ok {
				rh.buffer.Add(item)
			} else {
				input = nil
			}
		case output <- next:
			rh.buffer.Remove()
		case rh.length <- rh.buffer.Length():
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

func (rh *RetryHandler[T]) Close() {
	close(rh.input)
}

func (rh *RetryHandler[T]) Len() int {
	return <-rh.length
}

// Try 尝试操作消息
func (rh *RetryHandler[T]) Try(ctx context.Context, msg T) error {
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

// processMessage 循环处理异常消息
func (rh *RetryHandler[T]) processMessage(ctx context.Context) {
	retryItems := make([]*retryItem[T], 0)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done(): // 退出处理
			rh.Close()
			// todo 处理剩余消息
			// for rh.buffer.Length() > 0 {
			// 	item := rh.buffer.Remove().(*retryItem)
			// 	retryItems = append(retryItems, item)
			// }
			return
		case item := <-rh.output: // 缓存批量数据
			retryItems = append(retryItems, item)
		case <-ticker.C: // 定时批处理消息
			now := time.Now()
			newItems := make([]*retryItem[T], 0, len(retryItems))

			for _, item := range retryItems {
				if now.After(item.nextTime) || now.Equal(item.nextTime) {
					if err := rh.retry(ctx, item.message, item.attempt); err != nil {
						// 发生不可重试错误或超过可重试次数, 调用终极方案
						rh.handler.Final(ctx, item.message)
					}
				} else {
					newItems = append(newItems, item)
				}
			}
			retryItems = newItems
		}
	}
}

func (rh *RetryHandler[T]) retryMessage(ctx context.Context, msg T, err error, attempt int) error {
	if rh.opts.Strategy == nil || rh.opts.Strategy != nil && !rh.opts.Strategy.ShouldRetry(err, attempt) {
		return err
	}

	// 创建重试项
	item := &retryItem[T]{
		message:  msg,
		attempt:  attempt,
		nextTime: time.Now().Add(rh.opts.Strategy.NextBackoff(attempt)),
	}
	select {
	case rh.input <- item:
	case <-ctx.Done():
		return ctx.Err()
		// default:
		// todo 如果输入超过阈值, 降低发送频率
	}
	return nil
}

type retryItem[T any] struct {
	message  T
	attempt  int
	nextTime time.Time
}
