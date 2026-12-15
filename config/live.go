package config

import (
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"net"
	"strconv"
	"time"
)

type LiveListen struct {
	Enabled                  bool   `yaml:"enabled" json:"enabled"`
	Addr                     string `yaml:"addr" json:"addr"`
	AdvertisedAddr           string `yaml:"advertised_addr" json:"advertised_addr"`
	MaxHandshakes            int    `yaml:"max_handshakes" json:"max_handshakes"`
	HandshakeTimeout         string `yaml:"handshake_timeout" json:"handshake_timeout"`
	MaxSessions              int    `yaml:"max_sessions" json:"max_sessions"`
	MaxSessionsPerCheckpoint int    `yaml:"max_sessions_per_checkpoint" json:"max_sessions_per_checkpoint"`
}

func (l *LiveListen) Defaults() {
	if l.MaxHandshakes == 0 {
		l.MaxHandshakes = 10
	}
	if l.HandshakeTimeout == "" {
		l.HandshakeTimeout = "5s"
	}
	if l.MaxSessions == 0 {
		l.MaxSessions = 64
	}
	if l.MaxSessionsPerCheckpoint == 0 {
		l.MaxSessionsPerCheckpoint = 10
	}
}
func (l LiveListen) Validate(cluster bool) error {
	if !l.Enabled {
		return nil
	}
	l.Defaults()
	if cluster {
		return errors.New("checkpoint.live_listen requires a standalone node")
	}
	_, port, err := net.SplitHostPort(l.Addr)
	n, e := strconv.ParseUint(port, 10, 16)
	if err != nil || e != nil || n == 0 {
		return errors.New("invalid checkpoint.live_listen.addr")
	}
	if _, _, err = livesource.Authority(l.AdvertisedAddr); err != nil {
		return errors.New("invalid checkpoint.live_listen.advertised_addr")
	}
	d, e := time.ParseDuration(l.HandshakeTimeout)
	if e != nil || d < time.Millisecond || d.Milliseconds() > 1<<32-1 || l.MaxHandshakes < 1 || l.MaxSessions < 1 || l.MaxSessionsPerCheckpoint < 1 {
		return errors.New("invalid checkpoint.live_listen limits")
	}
	return nil
}
