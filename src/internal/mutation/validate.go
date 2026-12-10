// Package mutation provides task payload rules shared by the API and state machine.
package mutation

import (
	"errors"
	"slices"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
)

const MaxParticipants = 5
const DefaultPriority int32 = 5

func ValidateSet(p *pb.SetBody) error {
	if p == nil {
		return errors.New("entryBody is required")
	}
	if p.Priority != nil && (*p.Priority < 1 || *p.Priority > 5) {
		return errors.New("priority must be between 1 and 5")
	}
	if len(p.Participants) > MaxParticipants {
		return errors.New("participants cannot contain more than 5 entries")
	}
	return nil
}

func ValidateAppend(p *pb.AppendAction) error {
	if p == nil {
		return errors.New("appendParticipants action is required")
	}
	if len(p.Participants) > MaxParticipants {
		return errors.New("append cannot contain more than five participants")
	}
	return nil
}

func ValidateModify(p *pb.ModifyAction) error {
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
}

// Validate checks a PATCH operation at the API boundary.
func Validate(op *pb.Op) error {
	switch a := op.GetAction().(type) {
	case *pb.Op_AppendParticipants:
		return ValidateAppend(a.AppendParticipants)
	case *pb.Op_ModifyFields:
		return ValidateModify(a.ModifyFields)
	default:
		return errors.New("give exactly one of modifyFields or appendParticipants")
	}
}

// ApplyModify updates a privately owned entry from a validated payload.
func ApplyModify(e *pb.Entry, p *pb.ModifyAction) {
	if p.Title != nil {
		e.Title = *p.Title
	}
	if p.Description != nil {
		e.Description = *p.Description
	}
	if p.Priority != nil {
		e.Priority = *p.Priority
	}
	if p.Completed != nil {
		e.Completed = *p.Completed
	}
	if p.Participants != nil {
		e.Participants = slices.Clone(p.Participants.Participants)
	}
}

// ApplyAppend appends to a privately owned entry after checking the combined size.
func ApplyAppend(e *pb.Entry, p *pb.AppendAction) error {
	if len(e.Participants)+len(p.Participants) > MaxParticipants {
		return errors.New("resulting list exceeds five participants")
	}
	e.Participants = append(e.Participants, p.Participants...)
	return nil
}
