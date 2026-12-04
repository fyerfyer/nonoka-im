package conf

import (
	"os"
	"strconv"
	"strings"
)

// ApplyDataEnv overlays deployment environment variables on the YAML data
// configuration. Only non-empty variables are applied, so an unset variable
// keeps the YAML value. Nested structures are created on demand.
func ApplyDataEnv(d *Data) {
	if d == nil {
		return
	}

	if value, ok := envString("POSTGRES_DSN"); ok {
		ensureDatabase(d)
		d.Database.Source = value
	}
	if value, ok := envString("MONGODB_URI"); ok {
		ensureMongoDB(d)
		d.Mongodb.Uri = value
	}
	if value, ok := envString("MONGODB_DATABASE"); ok {
		ensureMongoDB(d)
		d.Mongodb.Database = value
	}
	if value, ok := envString("REDIS_MODE"); ok {
		ensureRedis(d)
		d.Redis.Mode = value
	}
	if value, ok := envString("REDIS_ADDR"); ok {
		ensureRedis(d)
		d.Redis.Addr = value
	}
	if value, ok := envList("REDIS_ADDRS"); ok {
		ensureRedis(d)
		d.Redis.Addrs = value
	}
	if value, ok := envString("REDIS_USERNAME"); ok {
		ensureRedis(d)
		d.Redis.Username = value
	}
	if value, ok := envString("REDIS_PASSWORD"); ok {
		ensureRedis(d)
		d.Redis.Password = value
	}
	if value, ok := envString("REDIS_DB"); ok {
		if db, err := strconv.Atoi(value); err == nil && db >= 0 {
			ensureRedis(d)
			d.Redis.Db = int32(db)
		}
	}
	if value, ok := envString("REDIS_MASTER_NAME"); ok {
		ensureRedis(d)
		d.Redis.MasterName = value
	}
	if value, ok := envList("KAFKA_BROKERS"); ok {
		ensureKafka(d)
		d.Kafka.Brokers = value
	}
	if value, ok := envString("KAFKA_TOPIC"); ok {
		ensureKafka(d)
		d.Kafka.Topic = value
	}
	if value, ok := envString("KAFKA_CONSUMER_GROUP"); ok {
		ensureKafka(d)
		d.Kafka.ConsumerGroup = value
	}
}

// ApplyAuthEnv overlays non-secret auth settings and the JWT secret from the
// environment. An empty AUTH_JWT_SECRET keeps the YAML value.
func ApplyAuthEnv(a *Auth) {
	if a == nil {
		return
	}
	if value, ok := envString("AUTH_JWT_SECRET"); ok {
		a.JwtSecret = value
	}
}

func ensureDatabase(d *Data) {
	if d.Database == nil {
		d.Database = &Data_Database{}
	}
}

func ensureMongoDB(d *Data) {
	if d.Mongodb == nil {
		d.Mongodb = &Data_MongoDB{}
	}
}

func ensureRedis(d *Data) {
	if d.Redis == nil {
		d.Redis = &Data_Redis{}
	}
}

func ensureKafka(d *Data) {
	if d.Kafka == nil {
		d.Kafka = &Data_Kafka{}
	}
}

func envString(key string) (string, bool) {
	value := strings.TrimSpace(os.Getenv(key))
	return value, value != ""
}

func envList(key string) ([]string, bool) {
	raw, ok := envString(key)
	if !ok {
		return nil, false
	}
	values := make([]string, 0, 4)
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part != "" {
			values = append(values, part)
		}
	}
	return values, len(values) > 0
}
