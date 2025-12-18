package retry

import "time"

const (
	DefaultBaseBackoff = 100 * time.Millisecond
	DefaultMaxBackoff  = 1 * time.Second
	DefaultRetries     = 3
)

type Options struct {
	ShouldRetryFunc ShouldRetryFunc // 根据错误判断是否应该停止重试
	Strategy        RetryStrategy   // 退避策略
}

type Option func(o *Options)

func NewOptions() *Options {
	opts := &Options{}
	applyDefault(opts)

	return opts
}

func applyDefault(o *Options) {
	o.ShouldRetryFunc = func(err error) bool {
		return err != nil
	}
	o.Strategy = NewConstantBackoff(DefaultRetries, DefaultBaseBackoff)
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
