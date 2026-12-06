package data

import (
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/conf"

	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNewRedisClientTopologyValidation(t *testing.T) {
	if _, err := newRedisClient(&conf.Data_Redis{Mode: "sentinel"}); err == nil {
		t.Fatal("sentinel without master name should fail")
	}
	if _, err := newRedisClient(&conf.Data_Redis{Mode: "sentinel", MasterName: "mymaster"}); err == nil {
		t.Fatal("sentinel without sentinels should fail")
	}
	if _, err := newRedisClient(&conf.Data_Redis{Mode: "cluster"}); err == nil {
		t.Fatal("cluster without addrs should fail")
	}
	if _, err := newRedisClient(&conf.Data_Redis{Mode: "bogus"}); err == nil {
		t.Fatal("unknown mode should fail")
	}
}

func TestNewRedisClientBuildsSingleNodeClient(t *testing.T) {
	client, err := newRedisClient(&conf.Data_Redis{
		Mode: "single", Addr: "127.0.0.1:6381",
		ReadTimeout: durationpb.New(200 * time.Millisecond),
	})
	if err != nil {
		t.Fatalf("single: %v", err)
	}
	if client == nil {
		t.Fatal("single client is nil")
	}
	_ = client.Close()
}

func TestNewRedisClientAcceptsLegacyAddrWithoutMode(t *testing.T) {
	client, err := newRedisClient(&conf.Data_Redis{Addr: "127.0.0.1:6379"})
	if err != nil {
		t.Fatalf("legacy addr: %v", err)
	}
	if client == nil {
		t.Fatal("legacy client is nil")
	}
	_ = client.Close()
}
