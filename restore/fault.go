package restore

import "context"

type FaultPoint string

const (
	BeforeComponent FaultPoint = "before_component"
	AfterTempWrite  FaultPoint = "after_temp_write"
	AfterPublish    FaultPoint = "after_publish"
	BeforeProgress  FaultPoint = "before_progress"
)

type Injector interface {
	Check(context.Context, FaultPoint, string) error
}

type NoFaults struct{}

func (NoFaults) Check(context.Context, FaultPoint, string) error { return nil }

type FuncInjector func(context.Context, FaultPoint, string) error

func (f FuncInjector) Check(ctx context.Context, p FaultPoint, component string) error {
	return f(ctx, p, component)
}
