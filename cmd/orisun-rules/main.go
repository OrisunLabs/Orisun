// Command orisun-rules converts rules, functions, types, views, and reactions
// between text, which people write, and the events that define them.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/OrisunLabs/Orisun/rules/notation"
	"github.com/goccy/go-json"
)

const usage = `usage: orisun-rules json [file]   turn text into events, one on each line
       orisun-rules text [file]   turn such events back into text

Without a file, standard input is read.
`

// event is a line of output: what to save.
type event struct {
	EventType string          `json:"event_type"`
	Data      json.RawMessage `json:"data"`
}

func main() {
	if len(os.Args) < 2 || len(os.Args) > 3 || os.Args[1] != "json" && os.Args[1] != "text" {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	name, input := "standard input", io.Reader(os.Stdin)
	if len(os.Args) == 3 {
		name = os.Args[2]
		file, err := os.Open(name)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer file.Close()
		input = file
	}
	convert := toText
	if os.Args[1] == "json" {
		convert = toJSON
	}
	// Nothing is written unless all of it can be, so that half a file is never
	// saved by mistake.
	var output bytes.Buffer
	err := convert(input, &output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
	if _, err := output.WriteTo(os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func toJSON(input io.Reader, output *bytes.Buffer) error {
	source, err := io.ReadAll(input)
	if err != nil {
		return err
	}
	definitions, err := notation.Read(string(source))
	if err != nil {
		return err
	}
	for _, definition := range definitions {
		line, err := json.MarshalWithOption(event{definition.EventType, json.RawMessage(definition.Data)}, json.DisableHTMLEscape())
		if err != nil {
			return err
		}
		output.Write(append(line, '\n'))
	}
	return nil
}

func toText(input io.Reader, output *bytes.Buffer) error {
	decoder := json.NewDecoder(input)
	for number := 1; ; number++ {
		var next event
		if err := decoder.Decode(&next); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return fmt.Errorf("event %d: %w", number, err)
		}
		text, err := notation.Print(notation.Definition{EventType: next.EventType, Data: string(next.Data)})
		if err != nil {
			return fmt.Errorf("event %d: %w", number, err)
		}
		if number > 1 {
			output.WriteByte('\n')
		}
		output.WriteString(text)
	}
}
