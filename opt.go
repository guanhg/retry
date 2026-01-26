package retry

import "time"

const (
	DefaultBaseBackoff = 100 * time.Millisecond
	DefaultMaxBackoff  = 1 * time.Second
	DefaultRetries     = 3
)

type Options struct {
	ShouldRetryFunc ShouldRetryFunc // 自定义可重试错误
	Strategy        RetryStrategy   // 退避策略
}

type Option func(o *Options)

func NewOptions() *Options {
	opts := &Options{}
	applyDefault(opts)

	return opts
}

func applyDefault(o *Options) {
	// 默认所有错误都可重试
	o.ShouldRetryFunc = nil
	// 默认不使用重试策略，即不重试
	o.Strategy = NewNoneRetry()
}

func WithShouldRetryFunc(should ShouldRetryFunc) Option {
	return func(o *Options) {
		o.ShouldRetryFunc = should
	}
}

func WithStrategy(s RetryStrategy) Option {
	return func(o *Options) {
		o.Strategy = s
	}
}
