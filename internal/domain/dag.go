package domain

import "time"

type DefinitionDependency struct {
	JobDefinitionID          string
	DependsOnJobDefinitionID string
	CreatedAt                time.Time
}

type JobInstanceDependency struct {
	JobInstanceID          string
	DependsOnJobInstanceID string
	Status                 string
	CreatedAt              time.Time
}
