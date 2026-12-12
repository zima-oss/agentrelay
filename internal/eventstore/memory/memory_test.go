package memory

import (
	"testing"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/eventstoretest"
)

func TestContract(t *testing.T) {
	eventstoretest.Run(t, func(*testing.T) eventstore.Store { return New() })
}
