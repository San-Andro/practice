package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const defaultRetryDelay = 500 * time.Millisecond

type Publisher struct {
	brokerBase string
	client     *http.Client
}

func NewPublisher(brokerURL string) *Publisher {
	return &Publisher{
		brokerBase: trimTrailingSlash(brokerURL),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (pub *Publisher) Publish(topic, payload string) error {
	endpoint := fmt.Sprintf("%s/publish?topic=%s", pub.brokerBase, url.QueryEscape(topic))
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewBufferString(payload))
	if err != nil {
		return fmt.Errorf("create publish request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := pub.client.Do(req)
	if err != nil {
		return fmt.Errorf("publish request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("publish failed: status=%d body=%s", resp.StatusCode, string(body))
	}
	return nil
}

type Consumer struct {
	brokerBase    string
	managerBase   string
	consumerGroup string
	client        *http.Client
	retryDelay    time.Duration
	batchSize     int
}

func NewConsumer(brokerURL, managerURL, groupID string) *Consumer {
	return &Consumer{
		brokerBase:    trimTrailingSlash(brokerURL),
		managerBase:   trimTrailingSlash(managerURL),
		consumerGroup: groupID,
		retryDelay:    defaultRetryDelay,
		batchSize:     1,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *Consumer) Subscribe(topic string, handler func(msg string) bool) error {
	for {
		offset, err := c.requestNextOffset(topic)
		if err != nil {
			return fmt.Errorf("get offset: %w", err)
		}

		if err := c.pollUntilAck(topic, offset, handler); err != nil {
			return err
		}
	}
}

func (c *Consumer) pollUntilAck(topic string, startOffset int, handler func(msg string) bool) error {
	offset := startOffset
	for {
		batch, err := c.fetchMessages(topic, offset, c.batchSize)
		if err != nil {
			return fmt.Errorf("consume at offset %d: %w", offset, err)
		}
		if len(batch) == 0 {
			time.Sleep(c.retryDelay)
			continue
		}

		if handler(batch[0]) {
			if err := c.sendAck(topic, offset+1); err != nil {
				return fmt.Errorf("commit offset %d: %w", offset+1, err)
			}
			return nil
		}

		time.Sleep(c.retryDelay)
	}
}

func (c *Consumer) requestNextOffset(topic string) (int, error) {
	body, err := json.Marshal(map[string]string{
		"topic": topic,
		"group": c.consumerGroup,
	})
	if err != nil {
		return 0, err
	}

	resp, err := c.client.Post(c.managerBase+"/offset/get", "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}

	var result struct {
		Offset int `json:"offset"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}
	return result.Offset, nil
}

func (c *Consumer) sendAck(topic string, offset int) error {
	body, err := json.Marshal(map[string]any{
		"topic":  topic,
		"group":  c.consumerGroup,
		"offset": offset,
	})
	if err != nil {
		return err
	}

	resp, err := c.client.Post(c.managerBase+"/offset/commit", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}
	return nil
}

func (c *Consumer) fetchMessages(topic string, offset, limit int) ([]string, error) {
	endpoint := fmt.Sprintf(
		"%s/consume?topic=%s&offset=%s&limit=%s",
		c.brokerBase,
		url.QueryEscape(topic),
		strconv.Itoa(offset),
		strconv.Itoa(limit),
	)

	resp, err := c.client.Get(endpoint)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}

	var result struct {
		Messages []string `json:"messages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Messages, nil
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
