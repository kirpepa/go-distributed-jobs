package service

import (
	"fmt"
	"sort"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type definitionGraph struct {
	parents  map[string][]string
	children map[string][]string
}

func buildDefinitionGraph(edges []domain.DefinitionDependency) definitionGraph {
	graph := definitionGraph{
		parents:  make(map[string][]string),
		children: make(map[string][]string),
	}

	for _, edge := range edges {
		graph.parents[edge.JobDefinitionID] = append(graph.parents[edge.JobDefinitionID], edge.DependsOnJobDefinitionID)
		graph.children[edge.DependsOnJobDefinitionID] = append(graph.children[edge.DependsOnJobDefinitionID], edge.JobDefinitionID)
	}

	for id := range graph.parents {
		sort.Strings(graph.parents[id])
	}
	for id := range graph.children {
		sort.Strings(graph.children[id])
	}

	return graph
}

func (g definitionGraph) reachableFrom(rootID string) []string {
	visited := map[string]struct{}{rootID: {}}
	queue := []string{rootID}
	order := make([]string, 0, 8)

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		order = append(order, current)

		children := append([]string(nil), g.children[current]...)
		sort.Strings(children)
		for _, childID := range children {
			if _, ok := visited[childID]; ok {
				continue
			}

			visited[childID] = struct{}{}
			queue = append(queue, childID)
		}
	}

	return order
}

func (g definitionGraph) topologicalOrder(definitionIDs []string) ([]string, error) {
	allowed := make(map[string]struct{}, len(definitionIDs))
	inDegree := make(map[string]int, len(definitionIDs))

	for _, definitionID := range definitionIDs {
		allowed[definitionID] = struct{}{}
		inDegree[definitionID] = 0
	}

	for _, definitionID := range definitionIDs {
		for _, parentID := range g.parents[definitionID] {
			if _, ok := allowed[parentID]; ok {
				inDegree[definitionID]++
			}
		}
	}

	ready := make([]string, 0, len(definitionIDs))
	for _, definitionID := range definitionIDs {
		if inDegree[definitionID] == 0 {
			ready = append(ready, definitionID)
		}
	}
	sort.Strings(ready)

	order := make([]string, 0, len(definitionIDs))
	for len(ready) > 0 {
		current := ready[0]
		ready = ready[1:]
		order = append(order, current)

		children := append([]string(nil), g.children[current]...)
		sort.Strings(children)
		for _, childID := range children {
			if _, ok := allowed[childID]; !ok {
				continue
			}

			inDegree[childID]--
			if inDegree[childID] == 0 {
				ready = append(ready, childID)
				sort.Strings(ready)
			}
		}
	}

	if len(order) != len(definitionIDs) {
		return nil, fmt.Errorf("topological order failed")
	}

	return order, nil
}

func wouldCreateDefinitionCycle(childDefinitionID string, parentDefinitionIDs []string, edges []domain.DefinitionDependency) bool {
	graph := buildDefinitionGraph(edges)
	graph.parents[childDefinitionID] = append([]string(nil), parentDefinitionIDs...)

	for parentID, children := range graph.children {
		filtered := children[:0]
		for _, childID := range children {
			if childID != childDefinitionID {
				filtered = append(filtered, childID)
			}
		}
		graph.children[parentID] = filtered
	}

	for _, parentID := range parentDefinitionIDs {
		graph.children[parentID] = append(graph.children[parentID], childDefinitionID)
		sort.Strings(graph.children[parentID])
	}

	targets := make(map[string]struct{}, len(parentDefinitionIDs))
	for _, parentID := range parentDefinitionIDs {
		targets[parentID] = struct{}{}
	}

	visited := make(map[string]struct{})
	var dfs func(string) bool
	dfs = func(current string) bool {
		if _, ok := targets[current]; ok {
			return true
		}
		if _, ok := visited[current]; ok {
			return false
		}

		visited[current] = struct{}{}
		for _, childID := range graph.children[current] {
			if dfs(childID) {
				return true
			}
		}

		return false
	}

	return dfs(childDefinitionID)
}
