package integration_test

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Legacy query-protocol SQS clients (AWS SDK for Java v1 and other pre-JSON
// SDKs) POST to /<account>/<queue> and omit QueueUrl from the form body. The
// request path identifies the queue.

func postSQSQuery(t *testing.T, path string, form url.Values) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+path, strings.NewReader(form.Encode()))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(b)
}

type sqsQueryReceiveXML struct {
	Result struct {
		Messages []struct {
			MessageId     string `xml:"MessageId"`
			ReceiptHandle string `xml:"ReceiptHandle"`
			Body          string `xml:"Body"`
		} `xml:"Message"`
	} `xml:"ReceiveMessageResult"`
}

type sqsQueryAttrsXML struct {
	Result struct {
		Attributes []struct {
			Name  string `xml:"Name"`
			Value string `xml:"Value"`
		} `xml:"Attribute"`
	} `xml:"GetQueueAttributesResult"`
}

func queuePathFromURL(t *testing.T, queueURL string) string {
	t.Helper()
	u, err := url.Parse(queueURL)
	require.NoError(t, err)
	return u.Path
}

func TestSQS_QueryProtocolPathQueueURL(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)

	created, err := c.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("query-path")})
	require.NoError(t, err)
	path := queuePathFromURL(t, aws.ToString(created.QueueUrl))

	// SendMessage addressed only by the path.
	status, body := postSQSQuery(t, path, url.Values{
		"Action":       {"SendMessage"},
		"Version":      {"2012-11-05"},
		"MessageBody":  {"hello from the path"},
		"DelaySeconds": {"0"},
	})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "SendMessageResponse")

	// ReceiveMessage addressed only by the path.
	status, body = postSQSQuery(t, path, url.Values{
		"Action":          {"ReceiveMessage"},
		"Version":         {"2012-11-05"},
		"WaitTimeSeconds": {"0"},
	})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "ReceiveMessageResponse")
	var received sqsQueryReceiveXML
	require.NoError(t, xml.Unmarshal([]byte(body), &received), body)
	require.Len(t, received.Result.Messages, 1)
	assert.Equal(t, "hello from the path", received.Result.Messages[0].Body)
	receiptHandle := received.Result.Messages[0].ReceiptHandle
	require.NotEmpty(t, receiptHandle)

	// GetQueueAttributes addressed only by the path.
	status, body = postSQSQuery(t, path, url.Values{
		"Action":          {"GetQueueAttributes"},
		"Version":         {"2012-11-05"},
		"AttributeName.1": {"All"},
	})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "GetQueueAttributesResponse")
	assert.Contains(t, body, "query-path")

	// SetQueueAttributes addressed only by the path.
	status, body = postSQSQuery(t, path, url.Values{
		"Action":            {"SetQueueAttributes"},
		"Version":           {"2012-11-05"},
		"Attribute.1.Name":  {"VisibilityTimeout"},
		"Attribute.1.Value": {"45"},
	})
	require.Equal(t, http.StatusOK, status, body)

	status, body = postSQSQuery(t, path, url.Values{
		"Action":          {"GetQueueAttributes"},
		"Version":         {"2012-11-05"},
		"AttributeName.1": {"VisibilityTimeout"},
	})
	require.Equal(t, http.StatusOK, status, body)
	var attrs sqsQueryAttrsXML
	require.NoError(t, xml.Unmarshal([]byte(body), &attrs), body)
	gotAttrs := map[string]string{}
	for _, a := range attrs.Result.Attributes {
		gotAttrs[a.Name] = a.Value
	}
	assert.Equal(t, "45", gotAttrs["VisibilityTimeout"])

	// TagQueue / ListQueueTags / UntagQueue addressed only by the path.
	status, body = postSQSQuery(t, path, url.Values{
		"Action":      {"TagQueue"},
		"Version":     {"2012-11-05"},
		"Tag.1.Key":   {"env"},
		"Tag.1.Value": {"test"},
	})
	require.Equal(t, http.StatusOK, status, body)
	status, body = postSQSQuery(t, path, url.Values{
		"Action":  {"ListQueueTags"},
		"Version": {"2012-11-05"},
	})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "ListQueueTagsResponse")
	assert.Contains(t, body, "env")
	status, body = postSQSQuery(t, path, url.Values{
		"Action":   {"UntagQueue"},
		"Version":  {"2012-11-05"},
		"TagKey.1": {"env"},
	})
	require.Equal(t, http.StatusOK, status, body)

	// DeleteMessage addressed only by the path.
	status, body = postSQSQuery(t, path, url.Values{
		"Action":        {"DeleteMessage"},
		"Version":       {"2012-11-05"},
		"ReceiptHandle": {receiptHandle},
	})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "DeleteMessageResponse")

	empty, err := c.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:            created.QueueUrl,
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     0,
	})
	require.NoError(t, err)
	assert.Empty(t, empty.Messages, "DeleteMessage by path must remove the message")
}

func TestSQS_QueryProtocolExplicitQueueURLWinsOverPath(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)

	first, err := c.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("query-path-a")})
	require.NoError(t, err)
	second, err := c.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("query-path-b")})
	require.NoError(t, err)

	// Post to queue A's path but name queue B explicitly in the body.
	status, body := postSQSQuery(t, queuePathFromURL(t, aws.ToString(first.QueueUrl)), url.Values{
		"Action":      {"SendMessage"},
		"Version":     {"2012-11-05"},
		"QueueUrl":    {aws.ToString(second.QueueUrl)},
		"MessageBody": {"for the body queue"},
	})
	require.Equal(t, http.StatusOK, status, body)

	fromFirst, err := c.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:            first.QueueUrl,
		MaxNumberOfMessages: 1,
	})
	require.NoError(t, err)
	assert.Empty(t, fromFirst.Messages, "the body QueueUrl must beat the request path")

	fromSecond, err := c.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:            second.QueueUrl,
		MaxNumberOfMessages: 1,
	})
	require.NoError(t, err)
	require.Len(t, fromSecond.Messages, 1)
	assert.Equal(t, "for the body queue", aws.ToString(fromSecond.Messages[0].Body))
}

func TestSQS_QueryProtocolRootWithoutQueueURLStillRejects(t *testing.T) {
	resetState(t)

	status, body := postSQSQuery(t, "/", url.Values{
		"Action":          {"ReceiveMessage"},
		"Version":         {"2012-11-05"},
		"WaitTimeSeconds": {"0"},
	})
	assert.Equal(t, http.StatusBadRequest, status, body)
	assert.Contains(t, body, "InvalidParameterValue")
	assert.Contains(t, body, "QueueUrl is required")
}
