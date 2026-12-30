package client

import (
	"context"
	"sync"
	"testing"

	"github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/utils"
)

func TestRouterRegistrationAndLookupShareSynchronization(t *testing.T) {
	c := NewStreamClient(WithAppCredential(NewAppCredentialConfig("local", "test")))
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		c.RegisterRouter(utils.SubscriptionTypeKSystem, "local", func(context.Context, *payload.DataFrame) (*payload.DataFrameResponse, error) {
			return payload.NewSuccessDataFrameResponse(), nil
		})
	}()
	go func() { defer wg.Done(); <-start; _, _ = c.GetHandler(utils.SubscriptionTypeKSystem, "ping") }()
	close(start)
	wg.Wait()
	if _, err := c.GetHandler(utils.SubscriptionTypeKSystem, "local"); err != nil {
		t.Fatal(err)
	}
}
