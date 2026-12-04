package conf

import (
	"reflect"
	"testing"
)

var dataEnvKeys = []string{
	"POSTGRES_DSN",
	"MONGODB_URI",
	"MONGODB_DATABASE",
	"REDIS_MODE",
	"REDIS_ADDR",
	"REDIS_ADDRS",
	"REDIS_USERNAME",
	"REDIS_PASSWORD",
	"REDIS_DB",
	"REDIS_MASTER_NAME",
	"KAFKA_BROKERS",
	"KAFKA_TOPIC",
	"KAFKA_CONSUMER_GROUP",
}

func clearDataEnv(t *testing.T) {
	t.Helper()
	for _, key := range dataEnvKeys {
		t.Setenv(key, "")
	}
}

func TestApplyDataEnvNil(t *testing.T) {
	ApplyDataEnv(nil)
	ApplyAuthEnv(nil)
}

func TestApplyDataEnvOverridesYAML(t *testing.T) {
	clearDataEnv(t)
	d := &Data{
		Database: &Data_Database{Source: "postgres://yaml"},
		Mongodb:  &Data_MongoDB{Uri: "mongodb://yaml", Database: "yaml_db"},
		Redis: &Data_Redis{
			Mode: "single", Addr: "yaml-redis:6379", Username: "yaml-user",
			Password: "yaml-pass", Db: 1, MasterName: "yaml-master",
		},
		Kafka: &Data_Kafka{
			Brokers: []string{"yaml-broker:9092"}, Topic: "yaml-topic", ConsumerGroup: "yaml-group",
		},
	}

	t.Setenv("POSTGRES_DSN", "postgres://env")
	t.Setenv("MONGODB_URI", "mongodb://env")
	t.Setenv("MONGODB_DATABASE", "env_db")
	t.Setenv("REDIS_MODE", "sentinel")
	t.Setenv("REDIS_ADDR", "env-redis:6379")
	t.Setenv("REDIS_ADDRS", " sentinel-1:26379, sentinel-2:26379 ,")
	t.Setenv("REDIS_USERNAME", "env-user")
	t.Setenv("REDIS_PASSWORD", "env-pass")
	t.Setenv("REDIS_DB", "7")
	t.Setenv("REDIS_MASTER_NAME", "env-master")
	t.Setenv("KAFKA_BROKERS", " kafka-1:9092, kafka-2:9092,")
	t.Setenv("KAFKA_TOPIC", "env-topic")
	t.Setenv("KAFKA_CONSUMER_GROUP", "env-group")

	ApplyDataEnv(d)

	if d.Database.Source != "postgres://env" {
		t.Fatalf("database source = %q", d.Database.Source)
	}
	if d.Mongodb.Uri != "mongodb://env" || d.Mongodb.Database != "env_db" {
		t.Fatalf("mongodb = %+v", d.Mongodb)
	}
	if d.Redis.Mode != "sentinel" || d.Redis.Addr != "env-redis:6379" {
		t.Fatalf("redis mode/addr = %q/%q", d.Redis.Mode, d.Redis.Addr)
	}
	if want := []string{"sentinel-1:26379", "sentinel-2:26379"}; !reflect.DeepEqual(d.Redis.Addrs, want) {
		t.Fatalf("redis addrs = %v, want %v", d.Redis.Addrs, want)
	}
	if d.Redis.Username != "env-user" || d.Redis.Password != "env-pass" {
		t.Fatalf("redis credentials = %q/%q", d.Redis.Username, d.Redis.Password)
	}
	if d.Redis.Db != 7 || d.Redis.MasterName != "env-master" {
		t.Fatalf("redis db/master = %d/%q", d.Redis.Db, d.Redis.MasterName)
	}
	if want := []string{"kafka-1:9092", "kafka-2:9092"}; !reflect.DeepEqual(d.Kafka.Brokers, want) {
		t.Fatalf("kafka brokers = %v, want %v", d.Kafka.Brokers, want)
	}
	if d.Kafka.Topic != "env-topic" || d.Kafka.ConsumerGroup != "env-group" {
		t.Fatalf("kafka topic/group = %q/%q", d.Kafka.Topic, d.Kafka.ConsumerGroup)
	}
}

func TestApplyDataEnvEmptyKeepsYAML(t *testing.T) {
	clearDataEnv(t)
	d := &Data{
		Database: &Data_Database{Source: "postgres://yaml"},
		Mongodb:  &Data_MongoDB{Uri: "mongodb://yaml", Database: "yaml_db"},
		Redis:    &Data_Redis{Mode: "cluster", Addrs: []string{"yaml-redis:6379"}, Db: 2},
		Kafka:    &Data_Kafka{Brokers: []string{"yaml-kafka:9092"}, Topic: "yaml-topic"},
	}
	ApplyDataEnv(d)

	if d.Database.Source != "postgres://yaml" ||
		d.Mongodb.Uri != "mongodb://yaml" || d.Mongodb.Database != "yaml_db" ||
		d.Redis.Mode != "cluster" || len(d.Redis.Addrs) != 1 || d.Redis.Db != 2 ||
		len(d.Kafka.Brokers) != 1 || d.Kafka.Topic != "yaml-topic" {
		t.Fatalf("empty env changed YAML config: %+v", d)
	}
}

func TestApplyDataEnvCreatesNilStructures(t *testing.T) {
	clearDataEnv(t)
	t.Setenv("POSTGRES_DSN", "postgres://env")
	t.Setenv("MONGODB_URI", "mongodb://env")
	t.Setenv("REDIS_ADDR", "env-redis:6379")
	t.Setenv("KAFKA_BROKERS", "env-kafka:9092")

	d := &Data{}
	ApplyDataEnv(d)

	if d.Database == nil || d.Mongodb == nil || d.Redis == nil || d.Kafka == nil {
		t.Fatalf("nested structures not created: %+v", d)
	}
	if d.Database.Source != "postgres://env" ||
		d.Mongodb.Uri != "mongodb://env" ||
		d.Redis.Addr != "env-redis:6379" ||
		len(d.Kafka.Brokers) != 1 || d.Kafka.Brokers[0] != "env-kafka:9092" {
		t.Fatalf("env not applied: %+v", d)
	}
}

func TestApplyDataEnvIgnoresInvalidRedisDB(t *testing.T) {
	clearDataEnv(t)
	t.Setenv("REDIS_DB", "not-a-number")
	d := &Data{Redis: &Data_Redis{Db: 3}}
	ApplyDataEnv(d)
	if d.Redis.Db != 3 {
		t.Fatalf("redis db = %d, want existing 3", d.Redis.Db)
	}
}

func TestApplyAuthEnv(t *testing.T) {
	t.Setenv("AUTH_JWT_SECRET", "")
	a := &Auth{JwtSecret: "yaml-secret"}
	ApplyAuthEnv(a)
	if a.JwtSecret != "yaml-secret" {
		t.Fatalf("empty env erased YAML secret: %q", a.JwtSecret)
	}

	t.Setenv("AUTH_JWT_SECRET", "env-secret")
	ApplyAuthEnv(a)
	if a.JwtSecret != "env-secret" {
		t.Fatalf("jwt secret = %q", a.JwtSecret)
	}
}
