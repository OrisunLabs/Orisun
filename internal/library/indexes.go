package library

import "github.com/OrisunLabs/Orisun/orisun"

type indexField struct {
	JsonKey   string `json:"json_key"`
	ValueType string `json:"value_type"`
}

type indexCondition struct {
	Key      string `json:"key"`
	Operator string `json:"operator"`
	Value    string `json:"value"`
}

type index struct {
	Name       string           `json:"name"`
	Fields     []indexField     `json:"fields"`
	Conditions []indexCondition `json:"conditions"`
	Combinator string           `json:"combinator"`
	State      string           `json:"state"`
}

type createIndexRequest struct {
	Boundary   string           `json:"boundary"`
	Name       string           `json:"name"`
	Fields     []indexField     `json:"fields"`
	Conditions []indexCondition `json:"conditions"`
	Combinator string           `json:"combinator"`
}

type indexRequest struct {
	Boundary string `json:"boundary"`
	Name     string `json:"name"`
}

type boundaryIndexesRequest struct {
	Boundary string `json:"boundary"`
}

// createIndex can run for a long time on a large boundary, so closing the store
// ends it.
func (s *store) createIndex(request createIndexRequest) (any, error) {
	fields := make([]orisun.BoundaryIndexField, len(request.Fields))
	for i, field := range request.Fields {
		fields[i] = orisun.BoundaryIndexField(field)
	}
	conditions := make([]orisun.BoundaryIndexCondition, len(request.Conditions))
	for i, condition := range request.Conditions {
		conditions[i] = orisun.BoundaryIndexCondition(condition)
	}
	return nil, s.embedded.CreateBoundaryIndex(s.waiting, request.Boundary, request.Name, fields, conditions, request.Combinator)
}

func (s *store) dropIndex(request indexRequest) (any, error) {
	return nil, s.embedded.DropBoundaryIndex(s.waiting, request.Boundary, request.Name)
}

func (s *store) listIndexes(request boundaryIndexesRequest) (any, error) {
	stored, err := s.embedded.ListBoundaryIndexes(s.calling, request.Boundary)
	if err != nil {
		return nil, err
	}
	indexes := make([]index, len(stored))
	for i, definition := range stored {
		indexes[i] = index{
			Name: definition.Name, Combinator: definition.Combinator, State: definition.State,
			Fields:     make([]indexField, len(definition.Fields)),
			Conditions: make([]indexCondition, len(definition.Conditions)),
		}
		for j, field := range definition.Fields {
			indexes[i].Fields[j] = indexField(field)
		}
		for j, condition := range definition.Conditions {
			indexes[i].Conditions[j] = indexCondition(condition)
		}
	}
	return map[string][]index{"indexes": indexes}, nil
}
