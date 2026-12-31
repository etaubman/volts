package volts

import "context"

func snippets(client *Client, topic Topic[map[string]any]) {
	_ = client.Supports("dx_read_v1")
	_, _ = topic.Get(context.Background(), "S-1048")
	_, _ = topic.GetMany(context.Background(), []string{"S-1048"})
	_, _ = topic.Describe(context.Background())
}
