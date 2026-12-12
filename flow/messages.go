package flow

import "context"

type Messages struct {
	Messages        []Message
	OriginalMessage Message
}

func NewMessages(msg Message) *Messages {
	ms := &Messages{
		Messages:        []Message{},
		OriginalMessage: msg,
	}

	return ms
}

// Copy returns a new Messages with its own slice of the same messages, whose
// OriginalMessage is a view of the original that is detached from the original's
// cancellation (so completion work can outlive it). The original message itself is left
// unchanged: its context still cancels as before.
//
// Every other method of the view delegates to the original message, so Ack, Nack and
// metadata changes still act on it. Use Unwrap on the view (see DetachedMessage) to reach
// the underlying concrete message.
func (ms *Messages) Copy() *Messages {
	messagesCopy := make([]Message, len(ms.Messages))
	copy(messagesCopy, ms.Messages)

	return &Messages{
		Messages:        messagesCopy,
		OriginalMessage: Detach(ms.OriginalMessage),
	}
}

// DetachedMessage is a Message whose context is detached from the wrapped message's
// cancellation. Context and SetContext act on the view only; everything else delegates to
// the wrapped message.
type DetachedMessage struct {
	Message
	ctx context.Context
}

// Detach returns a view of msg whose Context is context.WithoutCancel(msg.Context()).
// msg is not modified.
func Detach(msg Message) *DetachedMessage {
	ctx := msg.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	return &DetachedMessage{Message: msg, ctx: context.WithoutCancel(ctx)}
}

func (d *DetachedMessage) Context() context.Context { return d.ctx }

func (d *DetachedMessage) SetContext(ctx context.Context) { d.ctx = ctx }

// Unwrap returns the wrapped message.
func (d *DetachedMessage) Unwrap() Message { return d.Message }

var _ Message = (*DetachedMessage)(nil)
