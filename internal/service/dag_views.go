package service

import (
	"context"
	"sort"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type DefinitionGraphNode struct {
	Definition  domain.JobDefinition
	ParentCount int
	ChildCount  int
	IsRoot      bool
}

type DefinitionGraphResult struct {
	FocusDefinitionID string
	Nodes             []DefinitionGraphNode
	Edges             []domain.DefinitionDependency
}

func (s *DAGService) DefinitionGraph(ctx context.Context, definitionID string) (DefinitionGraphResult, error) {
	definitionsRepo := repositories.NewDefinitionRepository(s.pool)

	if _, err := definitionsRepo.GetByID(ctx, definitionID); err != nil {
		return DefinitionGraphResult{}, err
	}

	edges, err := definitionsRepo.ListAllDependencies(ctx)
	if err != nil {
		return DefinitionGraphResult{}, err
	}

	graph := buildDefinitionGraph(edges)
	componentIDs := connectedDefinitionComponent(definitionID, graph)
	definitions, err := definitionsRepo.ListByIDs(ctx, componentIDs)
	if err != nil {
		return DefinitionGraphResult{}, err
	}

	nodes := make([]DefinitionGraphNode, 0, len(componentIDs))
	for _, id := range componentIDs {
		definition := definitions[id]
		nodes = append(nodes, DefinitionGraphNode{
			Definition:  definition,
			ParentCount: len(graph.parents[id]),
			ChildCount:  len(graph.children[id]),
			IsRoot:      len(graph.parents[id]) == 0,
		})
	}

	componentSet := make(map[string]struct{}, len(componentIDs))
	for _, id := range componentIDs {
		componentSet[id] = struct{}{}
	}

	filteredEdges := make([]domain.DefinitionDependency, 0)
	for _, edge := range edges {
		if _, ok := componentSet[edge.JobDefinitionID]; !ok {
			continue
		}
		if _, ok := componentSet[edge.DependsOnJobDefinitionID]; !ok {
			continue
		}

		filteredEdges = append(filteredEdges, edge)
	}

	sort.SliceStable(nodes, func(i, j int) bool {
		if nodes[i].Definition.CreatedAt.Equal(nodes[j].Definition.CreatedAt) {
			return nodes[i].Definition.ID < nodes[j].Definition.ID
		}

		return nodes[i].Definition.CreatedAt.Before(nodes[j].Definition.CreatedAt)
	})

	return DefinitionGraphResult{
		FocusDefinitionID: definitionID,
		Nodes:             nodes,
		Edges:             filteredEdges,
	}, nil
}

func connectedDefinitionComponent(definitionID string, graph definitionGraph) []string {
	visited := make(map[string]struct{})
	queueIDs := []string{definitionID}

	for len(queueIDs) > 0 {
		current := queueIDs[0]
		queueIDs = queueIDs[1:]

		if _, ok := visited[current]; ok {
			continue
		}
		visited[current] = struct{}{}

		for _, parentID := range graph.parents[current] {
			if _, ok := visited[parentID]; !ok {
				queueIDs = append(queueIDs, parentID)
			}
		}

		for _, childID := range graph.children[current] {
			if _, ok := visited[childID]; !ok {
				queueIDs = append(queueIDs, childID)
			}
		}
	}

	items := make([]string, 0, len(visited))
	for id := range visited {
		items = append(items, id)
	}
	sort.Strings(items)

	return items
}
