package domain

import "errors"

var (
	ErrJobDefinitionNotFound                  = errors.New("job definition not found")
	ErrJobDefinitionConflict                  = errors.New("job definition already exists")
	ErrJobDefinitionInactive                  = errors.New("job definition is inactive")
	ErrInvalidCronExpression                  = errors.New("invalid cron expression")
	ErrInvalidJobPayload                      = errors.New("invalid job payload")
	ErrInvalidDedupKeyTemplate                = errors.New("invalid dedup key template")
	ErrUnsupportedJobType                     = errors.New("unsupported job type")
	ErrJobInstanceNotFound                    = errors.New("job instance not found")
	ErrExecutionGroupNotFound                 = errors.New("execution group not found")
	ErrDefinitionDependencyCycle              = errors.New("job definition dependency cycle detected")
	ErrDefinitionDependencySelf               = errors.New("job definition cannot depend on itself")
	ErrDefinitionDependencyScheduledChild     = errors.New("scheduled job definition cannot have upstream dependencies")
	ErrJobDefinitionManualTriggerRequiresRoot = errors.New("manual trigger is allowed only for root job definitions")
	ErrJobDefinitionDAGRunIncomplete          = errors.New("job definition DAG run requires all upstream definitions to belong to the same root component")
)
