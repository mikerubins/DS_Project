// Package mutation validates task patches shared by the REST and gRPC boundaries.
package mutation

import (
	"errors"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
)

const MaxParticipants = 5

func validateAppend(names []string) error {
	if len(names) > MaxParticipants {
		return errors.New("append cannot contain more than five participants")
	}
	return nil
}

// Validate checks the selected action. The resulting size of an append also
// depends on the current task and is checked when applying the mutation.
func Validate(m *pb.EntryMutables) error {
	switch a := m.GetAction().(type) {
	case *pb.EntryMutables_AppendParticipants:
		if a.AppendParticipants == nil {
			return errors.New("appendParticipants action is required")
		}
		return validateAppend(a.AppendParticipants.Participants)
	case *pb.EntryMutables_ModifyFields:
		p := a.ModifyFields
		if p == nil || (p.Title == nil && p.Description == nil && p.Participants == nil && p.Priority == nil && p.Completed == nil) {
			return errors.New("modifyFields requires at least one change")
		}
		if p.Priority != nil && (*p.Priority < 1 || *p.Priority > 5) {
			return errors.New("priority must be between 1 and 5")
		}
		if len(p.Participants.GetParticipants()) > MaxParticipants {
			return errors.New("participants cannot contain more than five entries")
		}
		return nil
	default:
		return errors.New("give exactly one of modifyFields or appendParticipants")
	}
}
