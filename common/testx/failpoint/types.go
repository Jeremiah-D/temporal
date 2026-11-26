package failpoint

import "fmt"

// Action is what a failpoint does when it executes.
type Action int32

const (
	ActionUnspecified Action = iota
	ActionOff
	ActionReturn
	ActionPanic
	ActionBlock
	ActionPause
	ActionCall
	// ActionOn fires without a value. Switch-style call sites check it with ExecuteSwitch.
	ActionOn
)

func (a Action) String() string {
	switch a {
	case ActionUnspecified:
		return "Unspecified"
	case ActionOff:
		return "Off"
	case ActionReturn:
		return "Return"
	case ActionPanic:
		return "Panic"
	case ActionBlock:
		return "Block"
	case ActionPause:
		return "Pause"
	case ActionCall:
		return "Call"
	case ActionOn:
		return "On"
	default:
		return fmt.Sprintf("Action(%d)", int32(a))
	}
}
