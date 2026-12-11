// Package peerconfig defines transport priority and budget values without IO dependencies.
package peerconfig

import (
	"errors"
	"time"
)

type Class uint8

const (
	P0 Class = iota
	P1
	P2
	P3
)
const MaxChunkBytes = 64 << 10

// EgressConfig is a budget for the shared node egress, in transport bytes
// (before TLS/QUIC overhead). Zero capacity disables pacing, not chunking,
// admission or metering. Configure capacity below measured physical goodput.
type EgressConfig struct {
	NoProgressTimeout time.Duration    `yaml:"no_progress_timeout"`
	ExchangeTimeout   time.Duration    `yaml:"exchange_timeout"`
	ServiceClasses    map[string]Class `yaml:"service_classes"`
	BytesPerSecond    int64            `yaml:"bytes_per_second"`
	ChunkBytes        int              `yaml:"chunk_bytes"`
	P1Percent         int              `yaml:"p1_percent"`
	P2Weight          int              `yaml:"p2_weight"`
	P3Weight          int              `yaml:"p3_weight"`
	P0BytesPerSecond  int64            `yaml:"p0_bytes_per_second"`
	P0BurstBytes      int              `yaml:"p0_burst_bytes"`
	P0Sources         []string         `yaml:"p0_sources"`
	QueueBytesPerPeer int              `yaml:"queue_bytes_per_peer"`
}

func (c EgressConfig) Normalize() (EgressConfig, error) {
	if c.NoProgressTimeout < 0 || c.ExchangeTimeout < 0 {
		return c, errors.New("exchange timeouts must not be negative")
	}
	for name, class := range c.ServiceClasses {
		if name == "" || class < P1 || class > P3 {
			return c, errors.New("tunnel service classes must be P1, P2 or P3")
		}
	}
	if c.ChunkBytes == 0 {
		c.ChunkBytes = MaxChunkBytes
	}
	if c.P1Percent == 0 {
		c.P1Percent = 30
	}
	if c.P2Weight == 0 {
		c.P2Weight = 3
	}
	if c.P3Weight == 0 {
		c.P3Weight = 1
	}
	if c.P0BurstBytes == 0 {
		c.P0BurstBytes = MaxChunkBytes
	}
	if c.QueueBytesPerPeer == 0 {
		c.QueueBytesPerPeer = 8 << 20
	}
	if c.P0BytesPerSecond == 0 {
		c.P0BytesPerSecond = c.BytesPerSecond / 10
	}
	if c.BytesPerSecond < 0 || c.ChunkBytes < 1 || c.ChunkBytes > MaxChunkBytes || c.P1Percent < 1 || c.P1Percent >= 100 || c.P2Weight < 1 || c.P3Weight < 1 || c.P0BurstBytes < 1 || c.QueueBytesPerPeer < c.ChunkBytes || c.P0BytesPerSecond < 0 {
		return c, errors.New("invalid egress budget")
	}
	if c.BytesPerSecond > 0 && float64(c.P0BytesPerSecond) >= float64(c.BytesPerSecond)*float64(100-c.P1Percent)/100 {
		return c, errors.New("P0 rate must leave the P1 share of total capacity")
	}
	return c, nil
}

func (c EgressConfig) Validate() error { _, err := c.Normalize(); return err }
