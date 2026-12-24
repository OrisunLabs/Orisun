package orisun

import (
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/stretchr/testify/require"
)

func TestValidateTagRejectsTextNoEventCanHold(t *testing.T) {
	for _, tag := range []Tag{
		{Key: "", Value: "a"},
		{Key: "account", Value: "a\x00b"},
		{Key: "account", Value: "a\xffb"},
		{Key: "acc\xffount", Value: "a"},
	} {
		require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(ValidateTag(tag.Key, tag.Value, tag.Operator)), "%q=%q", tag.Key, tag.Value)
	}
	require.NoError(t, ValidateTag("compte", "crédit €", ""))
}
