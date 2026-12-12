package schema

import (
	"errors"
	"fmt"
)

var errUnexpectedEnd = errors.New("unexpected end of JSON input")

// jsonScanner walks a JSON document without materializing tokens. It tracks
// byte offsets only, so a conforming payload allocates nothing.
type jsonScanner struct {
	data []byte
	pos  int
}

func (s *jsonScanner) skipSpace() {
	for s.pos < len(s.data) {
		switch s.data[s.pos] {
		case ' ', '\t', '\n', '\r':
			s.pos++
		default:
			return
		}
	}
}

func (s *jsonScanner) eof() bool  { return s.pos >= len(s.data) }
func (s *jsonScanner) peek() byte { return s.data[s.pos] }

func (s *jsonScanner) expect(c byte) error {
	if s.eof() || s.data[s.pos] != c {
		return fmt.Errorf("expected %q", c)
	}
	s.pos++
	return nil
}

// scanString consumes a JSON string at the opening quote and returns the raw
// content span between the quotes.
func (s *jsonScanner) scanString() (start, end int, err error) {
	if err := s.expect('"'); err != nil {
		return 0, 0, err
	}
	start = s.pos
	for s.pos < len(s.data) {
		c := s.data[s.pos]
		switch {
		case c == '"':
			end = s.pos
			s.pos++
			return start, end, nil
		case c == '\\':
			s.pos++
			if s.eof() {
				return 0, 0, errUnexpectedEnd
			}
			esc := s.data[s.pos]
			s.pos++
			if esc == 'u' {
				for i := 0; i < 4; i++ {
					if s.eof() || !isHexDigit(s.data[s.pos]) {
						return 0, 0, errors.New("invalid unicode escape")
					}
					s.pos++
				}
				continue
			}
			if !isSimpleEscape(esc) {
				return 0, 0, fmt.Errorf("invalid escape %q", esc)
			}
		case c < 0x20:
			return 0, 0, errors.New("control character in string")
		default:
			s.pos++
		}
	}
	return 0, 0, errUnexpectedEnd
}

// scanValue consumes one value and reports its JSON type plus the raw span used
// for sample extraction.
func (s *jsonScanner) scanValue(depth int) (kind string, start, end int, err error) {
	s.skipSpace()
	if s.eof() {
		return "", 0, 0, errUnexpectedEnd
	}
	start = s.pos

	switch c := s.peek(); {
	case c == '"':
		_, end, err = s.scanString()
		return TypeString, start + 1, end, err
	case c == '{':
		if depth >= maxDepth {
			return "", 0, 0, errors.New("nesting exceeds limit")
		}
		if err := s.skipContainer('{', depth+1); err != nil {
			return "", 0, 0, err
		}
		return TypeObject, start, s.pos, nil
	case c == '[':
		if depth >= maxDepth {
			return "", 0, 0, errors.New("nesting exceeds limit")
		}
		if err := s.skipContainer('[', depth+1); err != nil {
			return "", 0, 0, err
		}
		return TypeArray, start, s.pos, nil
	case c == 't':
		if err := s.expectLiteral("true"); err != nil {
			return "", 0, 0, err
		}
		return TypeBoolean, start, s.pos, nil
	case c == 'f':
		if err := s.expectLiteral("false"); err != nil {
			return "", 0, 0, err
		}
		return TypeBoolean, start, s.pos, nil
	case c == 'n':
		if err := s.expectLiteral("null"); err != nil {
			return "", 0, 0, err
		}
		return TypeNull, start, s.pos, nil
	case c == '-' || (c >= '0' && c <= '9'):
		if err := s.scanNumber(); err != nil {
			return "", 0, 0, err
		}
		return TypeNumber, start, s.pos, nil
	default:
		return "", 0, 0, fmt.Errorf("unexpected character %q", c)
	}
}

func (s *jsonScanner) skipContainer(open byte, depth int) error {
	closeCh := byte('}')
	if open == '[' {
		closeCh = ']'
	}
	if err := s.expect(open); err != nil {
		return err
	}
	s.skipSpace()
	if !s.eof() && s.peek() == closeCh {
		s.pos++
		return nil
	}
	for {
		s.skipSpace()
		if open == '{' {
			if _, _, err := s.scanString(); err != nil {
				return err
			}
			s.skipSpace()
			if err := s.expect(':'); err != nil {
				return err
			}
		}
		if _, _, _, err := s.scanValue(depth); err != nil {
			return err
		}
		s.skipSpace()
		if s.eof() {
			return errUnexpectedEnd
		}
		switch s.data[s.pos] {
		case ',':
			s.pos++
		case closeCh:
			s.pos++
			return nil
		default:
			return fmt.Errorf("expected ',' or %q", closeCh)
		}
	}
}

func (s *jsonScanner) scanNumber() error {
	if s.eof() {
		return errUnexpectedEnd
	}
	if s.peek() == '-' {
		s.pos++
	}
	if s.eof() {
		return errUnexpectedEnd
	}
	switch c := s.peek(); {
	case c == '0':
		s.pos++
	case c >= '1' && c <= '9':
		for !s.eof() && s.data[s.pos] >= '0' && s.data[s.pos] <= '9' {
			s.pos++
		}
	default:
		return errors.New("invalid number")
	}

	if !s.eof() && s.peek() == '.' {
		s.pos++
		if s.eof() || s.data[s.pos] < '0' || s.data[s.pos] > '9' {
			return errors.New("invalid fraction")
		}
		for !s.eof() && s.data[s.pos] >= '0' && s.data[s.pos] <= '9' {
			s.pos++
		}
	}

	if !s.eof() && (s.peek() == 'e' || s.peek() == 'E') {
		s.pos++
		if !s.eof() && (s.peek() == '+' || s.peek() == '-') {
			s.pos++
		}
		if s.eof() || s.data[s.pos] < '0' || s.data[s.pos] > '9' {
			return errors.New("invalid exponent")
		}
		for !s.eof() && s.data[s.pos] >= '0' && s.data[s.pos] <= '9' {
			s.pos++
		}
	}
	return nil
}

func (s *jsonScanner) expectLiteral(lit string) error {
	if len(s.data)-s.pos < len(lit) {
		return fmt.Errorf("expected %s", lit)
	}
	for i := 0; i < len(lit); i++ {
		if s.data[s.pos+i] != lit[i] {
			return fmt.Errorf("expected %s", lit)
		}
	}
	s.pos += len(lit)
	return nil
}

// checkEOF rejects trailing content after the top-level object.
func (s *jsonScanner) checkEOF() error {
	s.skipSpace()
	if !s.eof() {
		return errors.New("trailing data after object")
	}
	return nil
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isSimpleEscape(c byte) bool {
	switch c {
	case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		return true
	default:
		return false
	}
}
