package retry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestRetryFunc(t *testing.T) {
	exec := func(ctx context.Context) (string, error) {
		fmt.Println("TestRetryFunc")
		return "", NewRetryError("retry", errors.New("happy"))
	}

	Do(
		context.Background(),
		exec,
		WithStrategy(NewConstantBackoff(3, time.Second)),
		WithShouldRetryFunc(func(err error) bool {
			return true
		}),
	)
}
