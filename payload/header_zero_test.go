package payload

import "testing"

func TestZeroValueResponseAcceptsHeaders(t *testing.T) {
	var response DataFrameResponse
	response.SetHeader(DataFrameHeaderKMessageId, "local")
	if response.GetHeader(DataFrameHeaderKMessageId) != "local" {
		t.Fatal("header was not stored")
	}
}
