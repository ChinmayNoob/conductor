package llm

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// maxStream bounds a streamed answer, like an unstreamed one.
const maxStream = 8 << 20

// oaChunk is one piece of a streamed answer.
type oaChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Delta struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				oaToolCall
				Index int `json:"index"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// readStream puts a streamed answer back together, passing its text on as it
// arrives. An answer that breaks off is an error: half an answer must not be
// taken for a whole one.
func readStream(r io.Reader, req oaRequest, onText func(string)) (*Response, error) {
	out := &Response{Message: Message{Role: "assistant"}}
	var text strings.Builder
	var args [][]byte // of each tool call
	ended, counted := false, false

	lines := bufio.NewScanner(io.LimitReader(r, maxStream))
	lines.Buffer(nil, maxStream)
	for lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data:")
		if !ok {
			continue // blank lines, comments, event names
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			ended = true
			break
		}
		var c oaChunk
		if err := json.Unmarshal([]byte(data), &c); err != nil {
			return nil, fmt.Errorf("%w: unreadable answer: %w", ErrTransient, err)
		}
		if c.Error != nil {
			return nil, fmt.Errorf("%w: the answer broke off: %s", ErrTransient, c.Error.Message)
		}
		if c.ID != "" {
			out.ID = c.ID
		}
		if c.Model != "" {
			out.Model = c.Model
		}
		if c.Usage != nil {
			out.Usage, counted = Usage{InputTokens: c.Usage.PromptTokens, OutputTokens: c.Usage.CompletionTokens}, true
		}
		if len(c.Choices) == 0 {
			continue // the usage comes in a chunk of its own
		}
		choice := c.Choices[0]
		if choice.FinishReason != "" {
			out.FinishReason, ended = choice.FinishReason, true
		}
		if choice.Delta.Content != "" {
			text.WriteString(choice.Delta.Content)
			if onText != nil {
				onText(choice.Delta.Content)
			}
		}
		for _, tc := range choice.Delta.ToolCalls {
			if tc.Index < 0 || tc.Index > len(args) {
				return nil, fmt.Errorf("%w: unreadable answer: tool call %d after %d", ErrTransient, tc.Index, len(args))
			}
			if tc.Index == len(args) {
				args = append(args, nil)
				out.Message.ToolCalls = append(out.Message.ToolCalls, ToolCall{})
			}
			call := &out.Message.ToolCalls[tc.Index]
			if tc.ID != "" {
				call.ID = tc.ID
			}
			if tc.Function.Name != "" {
				call.Name = tc.Function.Name
			}
			args[tc.Index] = append(args[tc.Index], tc.Function.Arguments...)
		}
	}
	if err := lines.Err(); err != nil && !ended {
		return nil, fmt.Errorf("%w: reading the answer: %w", ErrTransient, err)
	}
	if !ended {
		return nil, fmt.Errorf("%w: the answer broke off", ErrTransient)
	}
	out.Message.Content = text.String()
	for i := range args {
		out.Message.ToolCalls[i].Arguments = string(args[i])
	}
	if !counted {
		out.Usage = estimateUsage(req, out.Message)
	}
	return out, nil
}

// estimateUsage guesses at four characters a token what an answer spent, for
// servers that don't say when they stream. Counting nothing would leave
// budgets without effect.
func estimateUsage(req oaRequest, answer Message) Usage {
	in, out := 0, len(answer.Content)
	for _, m := range req.Messages {
		in += len(derefStr(m.Content))
		for _, tc := range m.ToolCalls {
			in += len(tc.Function.Name) + len(tc.Function.Arguments)
		}
	}
	for _, tc := range answer.ToolCalls {
		out += len(tc.Name) + len(tc.Arguments)
	}
	return Usage{InputTokens: in/4 + 1, OutputTokens: out/4 + 1}
}
