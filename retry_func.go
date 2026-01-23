package retry

import (
	"context"
	"errors"
	"time"
)

// OnRetryFunc 重试发生时的回调函数
// 参数说明:
//   - currentAttempt: 当前尝试次数 (0 代表首次执行, 1 代表第一次重试, 以此类推)
//   - err: 本次执行的错误
type OnRetryFunc func(currentAttempt int, err error)

// ExecFunc 执行的函数
// 参数说明:
//   - ctx: 上下文对象,用于控制超时和取消
//
// 返回值说明:
//   - T: 执行结果
//   - error: 执行过程中的错误
type ExecFunc[T any] func(ctx context.Context) (T, error)

type retry[T any] struct {
	opts *Options
}

// New 创建一个新的重试器
// 参数说明:
//   - opts: 可选的配置选项
//
// 返回值说明:
//   - *retry[T]: 重试器实例
//
// 举例:
//
//	retry := New[string](WithRetryTimes(3), WithBackoff(NewBackoff()))
func NewRetryFunc[T any](opts ...Option) *retry[T] {
	options := NewOptions()
	for _, opt := range opts {
		opt(options)
	}

	return &retry[T]{
		opts: options,
	}
}

// Do 执行带重试的操作
// 参数说明:
//   - ctx: 上下文对象,用于控制超时和取消
//   - exec: 需要执行的函数
//
// 返回值说明:
//   - T: 执行成功时的结果
//   - error: 执行失败时的错误,包含所有重试过程中的错误信息
//
// 注意事项:
//   - 默认情况下,重试次数为3次
//   - ctx超时控制依赖于 exec 函数内部对 ctx 的检查。如果 exec 函数在 ctx 超时后才返回成功，
//     并且没有检查 ctx.Done()，则可能会被视为成功。建议 exec 函数内部严格遵守 ctx。
//   - 当 ShouldRetryFunc 返回 false 时会立即停止重试，并返回所有已收集的错误。
//   - 当重试一直失败，所有的错误会通过 errors.Join 合并返回。
//
// 举例:
//
//	result, err := Do(context.Background(), func(ctx context.Context) (string, error) {
//	    return "hello", nil
//	})
func (r *retry[T]) Do(ctx context.Context, exec ExecFunc[T]) (T, error) {
	var result T
	var err error
	errs := make([]error, 1)

	if ctx == nil {
		ctx = context.Background()
	}

	if exec == nil {
		return result, errors.New("exec function cannot be nil")
	}
	var attempt = 0
	for {
		result, err = exec(ctx)
		if err == nil {
			return result, nil
		}

		errs = append(errs, err)
		if r.opts.ShouldRetryFunc != nil {
			err = WrapErrorWithShould("retry", err, r.opts.ShouldRetryFunc)
		}
		if r.opts.Strategy == nil || r.opts.Strategy != nil && !r.opts.Strategy.ShouldRetry(err, attempt) {
			return result, mergeErrors(errs)
		}

		attempt++
		delay := r.opts.Strategy.NextBackoff(attempt)

		if delay == 0 {
			return result, mergeErrors(errs)
		}
		select {
		case <-ctx.Done():
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
			}
			return result, mergeErrors(errs)
		case <-time.After(delay):

		}
	}
}

// Do 执行带重试的函数调用 (方便使用的封装函数)
//
// 参数说明:
//   - ctx: 上下文对象,用于控制超时和取消
//   - exec: 需要执行的函数
//   - opts: 重试选项配置
//
// 返回值说明:
//   - T: 执行成功时的返回值
//   - error: 执行失败时的错误信息
//
// 参见 [retry.Do]
// 举例:
//
//	result, err := Do(context.Background(), func(ctx context.Context) (int, error) {
//	    return 42, nil
//	})
func Do[T any](ctx context.Context, exec ExecFunc[T], opts ...Option) (T, error) {
	r := NewRetryFunc[T](opts...)
	return r.Do(ctx, exec)
}

// mergeErrors 合并多个错误信息
// 参数说明:
//   - errs: 错误列表
//
// 返回值说明:
//   - error: 合并后的错误
//
// 注意事项:
//   - 如果错误列表为空,返回nil
//   - 使用errors.Join 合并错误信息
func mergeErrors(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	return errors.Join(errs...)
}
