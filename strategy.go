package retry

import (
	"errors"
	"time"
)

// ------------------------ RetryStrategy ------------------------
// RetryStrategy 定义重试策略接口
type RetryStrategy interface {
	ShouldRetry(error, int) bool
	NextBackoff(int) time.Duration
}

// NoneRetry 不进行重试的策略
type NoneRetry struct{}

func NewNoneRetry() RetryStrategy {
	return &NoneRetry{}
}

func (r *NoneRetry) ShouldRetry(err error, attempt int) bool {
	return false // 不重试
}
func (r *NoneRetry) NextBackoff(attempt int) time.Duration {
	return 0 // 不等待
}

// ConstantBackoff 常数退避重试策略
type ConstantBackoff struct {
	BaseBackoff time.Duration // 基础重试间隔
	MaxRetries  int           // 最大重试次数
}

func NewConstantBackoff(maxRetries int, baseBackoff time.Duration) RetryStrategy {
	return &ConstantBackoff{
		BaseBackoff: baseBackoff,
		MaxRetries:  maxRetries,
	}
}

func (r *ConstantBackoff) ShouldRetry(err error, attempt int) bool {
	if attempt >= r.MaxRetries || err == nil {
		return false
	}
	var retryErr *RetryError
	return errors.As(err, &retryErr)
}

func (r *ConstantBackoff) NextBackoff(attempt int) time.Duration {
	if attempt >= r.MaxRetries {
		return 0
	}
	return r.BaseBackoff
}

// ExponentialBackoff 指数退避重试策略
type ExponentialBackoff struct {
	MaxRetries  int
	MaxBackoff  time.Duration
	BaseBackoff time.Duration
}

func NewExponentialBackoff(maxRetries int, maxBackoff, baseBackoff time.Duration) RetryStrategy {
	return &ExponentialBackoff{
		MaxRetries:  maxRetries,
		BaseBackoff: baseBackoff,
		MaxBackoff:  maxBackoff,
	}
}

func (r *ExponentialBackoff) ShouldRetry(err error, attempt int) bool {
	if attempt >= r.MaxRetries || err == nil {
		return false
	}

	var retryErr *RetryError
	return errors.As(err, &retryErr)
}

func (r *ExponentialBackoff) NextBackoff(attempt int) time.Duration {
	backoff := r.BaseBackoff * time.Duration(1<<attempt)
	if backoff > r.MaxBackoff {
		return r.MaxBackoff
	}
	return backoff
}
