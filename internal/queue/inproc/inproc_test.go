package inproc

import (
	"testing"

	"github.com/zima-oss/agentrelay/internal/queue"
	"github.com/zima-oss/agentrelay/internal/queue/queuetest"
)

func TestContract(t *testing.T) {
	queuetest.Run(t, func(*testing.T) queue.Queue { return New() })
}
