package pubsub

import "fmt"

// Subscription is the reply of the server to a subscribe command or to
// an unsubscribe command. The reply confirms the subscription to a
// name, or the unsubscription from a name.
type Subscription struct {
	// Kind is the command that the reply confirms: "subscribe",
	// "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe" or
	// "sunsubscribe".
	Kind string
	// Channel is the name of the channel, the pattern or the shard
	// channel that the reply is about.
	Channel string
	// Count is the number of names that the receiving handle is
	// subscribed to. For a reply about a channel or a pattern, the count
	// covers the channels and the patterns of the handle. For a reply
	// about a shard channel, the count covers only the shard channels of
	// the handle. The count differs from the count of the server, which
	// covers every handle on the shared connection.
	Count int
}

func (m *Subscription) String() string {
	return fmt.Sprintf("%s: %s", m.Kind, m.Channel)
}

// Message is a message that another client published with the PUBLISH
// command or with the SPUBLISH command.
type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

func (m *Message) String() string {
	return fmt.Sprintf("Message<%s: %s>", m.Channel, m.Payload)
}

// Pong is the reply of the server to a PING command or to a
// CLIENT SETNAME command on the shared connection. The manager delivers
// the reply to the handle that wrote the command.
type Pong struct {
	Payload string
}

func (p *Pong) String() string {
	if p.Payload != "" {
		return fmt.Sprintf("Pong<%s>", p.Payload)
	}
	return "Pong"
}

// pubSubString returns the element at reply[i] as a string. The second
// result is false when reply has no element i or when that element is
// not a string.
func pubSubString(reply []any, i int) (string, bool) {
	if i >= len(reply) {
		return "", false
	}
	s, ok := reply[i].(string)
	return s, ok
}

// parsePubSubMessage converts a raw pub/sub reply (e.g. ["message",
// channel, payload]) into a *Subscription, *Message, *shardMessage,
// *patternMessage or *Pong. The wrapper types carry the frame kind:
// routing must not infer it from Message fields (an empty Pattern is a
// valid pattern, not a discriminator). Malformed frames are reported as
// errUnsupportedMessage or errUnsupportedPayload, never panics: the
// caller is the manager's listen goroutine, where a panic would crash
// the process.
func parsePubSubMessage(reply any) (any, error) {
	switch reply := reply.(type) {
	case string:
		return &Pong{
			Payload: reply,
		}, nil
	case []any:
		kind, ok := pubSubString(reply, 0)
		if !ok {
			return nil, fmt.Errorf("%w: malformed frame %#v", errUnsupportedMessage, reply)
		}
		switch kind {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe":
			if len(reply) < 3 {
				return nil, fmt.Errorf("%w: %q with %d element(s)", errUnsupportedMessage, kind, len(reply))
			}
			count, ok := reply[2].(int64)
			if !ok {
				return nil, fmt.Errorf("%w: %q with non-integer count %T", errUnsupportedMessage, kind, reply[2])
			}
			// The channel element can be nil in the reply to an
			// unsubscribe command. pubSubString then returns an empty
			// string, and the code ignores the second result.
			channel, _ := pubSubString(reply, 1)
			return &Subscription{
				Kind:    kind,
				Channel: channel,
				Count:   int(count),
			}, nil
		case "message", "smessage":
			channel, ok := pubSubString(reply, 1)
			if !ok || len(reply) < 3 {
				return nil, fmt.Errorf("%w: %q with %d element(s)", errUnsupportedMessage, kind, len(reply))
			}
			var msg *Message
			switch payload := reply[2].(type) {
			case string:
				msg = &Message{
					Channel: channel,
					Payload: payload,
				}
			case []any:
				ss := make([]string, len(payload))
				for i := range payload {
					s, ok := pubSubString(payload, i)
					if !ok {
						return nil, fmt.Errorf("%w: non-string element %T", errUnsupportedPayload, payload[i])
					}
					ss[i] = s
				}
				msg = &Message{
					Channel:      channel,
					PayloadSlice: ss,
				}
			default:
				return nil, fmt.Errorf("%w: %T", errUnsupportedPayload, payload)
			}
			if kind == "smessage" {
				return &shardMessage{msg}, nil
			}
			return msg, nil
		case "pmessage":
			pattern, ok1 := pubSubString(reply, 1)
			channel, ok2 := pubSubString(reply, 2)
			payload, ok3 := pubSubString(reply, 3)
			if !ok1 || !ok2 || !ok3 {
				return nil, fmt.Errorf("%w: malformed %q frame", errUnsupportedMessage, kind)
			}
			return &patternMessage{&Message{
				Pattern: pattern,
				Channel: channel,
				Payload: payload,
			}}, nil
		case "pong":
			payload, ok := pubSubString(reply, 1)
			if !ok {
				return nil, fmt.Errorf("%w: malformed %q frame", errUnsupportedMessage, kind)
			}
			return &Pong{
				Payload: payload,
			}, nil
		default:
			return nil, fmt.Errorf("%w: %q", errUnsupportedMessage, kind)
		}
	default:
		return nil, fmt.Errorf("%w: %#v", errUnsupportedMessage, reply)
	}
}
