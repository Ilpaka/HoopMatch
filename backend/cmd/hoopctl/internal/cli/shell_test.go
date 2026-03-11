package cli

import (
	"testing"

	"github.com/stretchr/testify/assert"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
)

func TestSplitArgs_Plain(t *testing.T) {
	t.Parallel()
	got := splitArgs("register a@a longpw Alice")
	assert.Equal(t, []string{"register", "a@a", "longpw", "Alice"}, got)
}

func TestSplitArgs_Quoted(t *testing.T) {
	t.Parallel()
	got := splitArgs(`register a@a longpw "John Doe"`)
	assert.Equal(t, []string{"register", "a@a", "longpw", "John Doe"}, got)
}

func TestSplitArgs_MultipleSpaces(t *testing.T) {
	t.Parallel()
	got := splitArgs("match    submit  abc 21 19")
	assert.Equal(t, []string{"match", "submit", "abc", "21", "19"}, got)
}

func TestShort(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "abc12345", short("abc12345-1111-2222-3333-444444444444"))
	assert.Equal(t, "no", short("no-dashes-here-but-long-enough"))
	assert.Equal(t, "short", short("short"))
	assert.Equal(t, "veryverylong", short("veryverylongnodashesatall"))
}

func TestFormatFor(t *testing.T) {
	t.Parallel()
	assert.Equal(t, matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE, formatFor("1v1"))
	assert.Equal(t, matchv1.MatchFormat_MATCH_FORMAT_TWO_VS_TWO, formatFor("2V2"))
	assert.Equal(t, matchv1.MatchFormat_MATCH_FORMAT_THREE_VS_THREE, formatFor("3v3"))
	assert.Equal(t, matchv1.MatchFormat_MATCH_FORMAT_FIVE_VS_FIVE, formatFor("5v5"))
	assert.Equal(t, matchv1.MatchFormat_MATCH_FORMAT_UNSPECIFIED, formatFor("nonsense"))
}
