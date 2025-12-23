package store

import (
	"context"
	"cube/task"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"reflect"
	"time"

	"github.com/boltdb/bolt"
	"github.com/redis/go-redis/v9"
	"go.etcd.io/etcd/client/v3"
)

type Store[T any] interface {
	Put(key string, value *T) error
	Get(key string) (*T, error)
	List() ([]*T, error)
	Count() (int, error)
}

type InMemoryTaskStore struct {
	Db map[string]*task.Task
}

func NewInMemoryTaskStore() *InMemoryTaskStore {
	return &InMemoryTaskStore{
		Db: make(map[string]*task.Task),
	}
}

func (i *EtcdStore[T]) Put(key string, value *T) error {
	log.Println("Putting value into Etcd store")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var buf []byte
	buf, err := json.Marshal(value)
	if err != nil {
		log.Fatalf("Error marshaling %v", value)
	}
	log.Println("2 Putting value into Etcd store")

	_, err = i.Client.Put(ctx, key, string(buf))
	log.Println("3 Putting value into Etcd store")

	if err != nil {
		log.Fatalf("failed to set key:%s err: %v", key, err)
	}
	log.Println("Stored value into Etcd store")
	return nil
}

func (i *RedisStore[T]) Put(key string, value *T) error {
	var ctx = context.Background()
	var buf []byte
	buf, err := json.Marshal(value)
	if err != nil {
		log.Fatalf("Error marshaling %v", value)
	}

	if err := i.Client.Set(ctx, key, buf, 0).Err(); err != nil {
		log.Fatalf("failed to set key:%s err: %v", key, err)
	}
	return nil
}

func (i *EtcdStore[T]) Get(key string) (*T, error) {
	var ctx = context.Background()
	resp, err := i.Client.Get(ctx, key)
	if err == redis.Nil {
		return nil, fmt.Errorf("key %s does not exist", key)
	} else if err != nil {
		return nil, fmt.Errorf("failed to get key %s, err: %v", key, err)
	}

	// Retrieve and print the value (it is stored as a string, so convert it back to []byte)
	for _, ev := range resp.Kvs {
		key := ev.Key
		value := ev.Value
		fmt.Printf("Key: %s, Value (binary data): %s\n", key, value)

		var val T
		err = json.Unmarshal([]byte(ev.Value), &val)
		if err != nil {
			log.Fatalf("Error getting key %s: %v", key, err)
			return nil, err
		}
		return &val, nil
	}
	return nil, fmt.Errorf("key %s not found", key)
}

func (i *RedisStore[T]) Get(key string) (*T, error) {
	var ctx = context.Background()
	keyval, err := i.Client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, fmt.Errorf("key %s does not exist", key)
	} else if err != nil {
		return nil, fmt.Errorf("failed to get key %s, err: %v", key, err)
	}
	var val T
	err = json.Unmarshal([]byte(keyval), &val)
	if err != nil {
		log.Fatalf("Error getting key %s: %v", key, err)
		return nil, err
	}
	return &val, nil
}

func (i *InMemoryTaskStore) Put(key string, value *task.Task) error {
	i.Db[key] = value
	return nil
}

func (i *EtcdStore[T]) List() ([]*T, error) {
	var tasks []*T
	// Get all keys and values (use "" as the prefix to fetch all)
	resp, err := i.Client.Get(context.Background(), "", clientv3.WithPrefix()) // WithPrefix gets all keys
	if err != nil {
		log.Fatal(err)
	}
	// Iterate over the response and print all key-value pairs
	for _, ev := range resp.Kvs {
		fmt.Printf("Key: %s, Value: %s\n", ev.Key, ev.Value)
		var task T
		err = json.Unmarshal([]byte(ev.Value), &task)
		if err != nil {
			log.Printf("Error converting key %s: %v", ev.Key, ev.Value)
			continue
		}
		tasks = append(tasks, &task)
	}
	return tasks, nil
}

func (i *RedisStore[T]) List() ([]*T, error) {
	ctx := context.Background()
	var cursor uint64
	var tasks []*T
	var zero T
	t := reflect.TypeOf(zero).String()

	for {
		keys, cursor, err := i.Client.Scan(ctx, cursor, t+":"+"*", 100).Result()
		if err != nil {
			return nil, fmt.Errorf("scan error: %v", err)
		}
		// Get values for each key
		for _, key := range keys {
			val, err := i.Client.Get(ctx, key).Result()
			var task T
			err = json.Unmarshal([]byte(val), &task)
			if err != nil {
				log.Printf("Error getting key %s: %v", key, err)
				continue
			}
			tasks = append(tasks, &task)
		}
		if cursor == 0 {
			break
		}
	}
	return tasks, nil
}

func (i *RedisStore[T]) Count() (int, error) {
	ctx := context.Background()
	count, err := i.Client.DBSize(ctx).Result()
	return int(count), err
}

func (i *EtcdStore[T]) Count() (int, error) {
	// Get all keys and values (use "" as the prefix to fetch all)
	resp, err := i.Client.Get(context.Background(), "", clientv3.WithPrefix()) // WithPrefix gets all keys
	if err != nil {
		log.Fatal(err)
	}
	return int(len(resp.Kvs)), nil
}

func (i *InMemoryTaskStore) Get(key string) (*task.Task, error) {
	t, ok := i.Db[key]
	if !ok {
		return nil, fmt.Errorf("task with key %s does not exist", key)
	}

	return t, nil
}

func (i *InMemoryTaskStore) List() ([]*task.Task, error) {
	var tasks []*task.Task
	for _, t := range i.Db {
		tasks = append(tasks, t)
	}
	return tasks, nil
}

func (i *InMemoryTaskStore) Count() (int, error) {
	return len(i.Db), nil
}

type InMemoryTaskEventStore struct {
	Db map[string]*task.TaskEvent
}

func NewInMemoryTaskEventStore() *InMemoryTaskEventStore {
	return &InMemoryTaskEventStore{
		Db: make(map[string]*task.TaskEvent),
	}
}

func (i *InMemoryTaskEventStore) Put(key string, value *task.TaskEvent) error {
	i.Db[key] = value
	return nil
}

func (i *InMemoryTaskEventStore) Get(key string) (*task.TaskEvent, error) {
	e, ok := i.Db[key]
	if !ok {
		return nil, fmt.Errorf("task event with key %s does not exist", key)
	}

	return e, nil
}

func (i *InMemoryTaskEventStore) List() ([]*task.TaskEvent, error) {
	var events []*task.TaskEvent
	for _, e := range i.Db {
		events = append(events, e)
	}
	return events, nil
}

func (i *InMemoryTaskEventStore) Count() (int, error) {
	return len(i.Db), nil
}

type TaskStore struct {
	Db       *bolt.DB
	DbFile   string
	FileMode os.FileMode
	Bucket   string
}

type EtcdStore[T any] struct {
	Client *clientv3.Client
	//Value  T
}

type RedisStore[T any] struct {
	Client *redis.Client
	//Value  T
}

func NewEtcdStore[T any]() (*EtcdStore[T], error) {
	log.Println("Connecting to Etcd...")
	// Create a new etcd client
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"}, // etcd endpoint
		DialTimeout: 1 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	return &EtcdStore[T]{Client: cli}, nil
}

func NewRedisStore[T any]() (*RedisStore[T], error) {
	log.Println("Connecting to Redis...")
	// 1. Create a client
	rdb := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379", // Redis address
		Password: "",               // no password set
		DB:       0,                // use default DB
	})
	return &RedisStore[T]{Client: rdb}, nil
}

func (t *RedisStore[T]) Close() {
	if err := t.Client.Close(); err != nil {
		log.Printf("error closing redis: %v", err)
	}
}

func (t *EtcdStore[T]) Close() {
	if err := t.Client.Close(); err != nil {
		log.Printf("error closing redis: %v", err)
	}
}

func NewTaskStore(file string, mode os.FileMode, bucket string) (*TaskStore, error) {
	db, err := bolt.Open(file, mode, nil)
	if err != nil {
		return nil, fmt.Errorf("unable to open %v", file)
	}
	t := TaskStore{
		DbFile:   file,
		FileMode: mode,
		Db:       db,
		Bucket:   bucket,
	}

	err = t.CreateBucket()
	if err != nil {
		log.Printf("bucket already exists, will use it instead of creating new one")
	}

	return &t, nil

}

func (t *TaskStore) Close() {
	t.Db.Close()
}

func (t *TaskStore) Count() (int, error) {
	taskCount := 0
	err := t.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("tasks"))
		b.ForEach(func(k, v []byte) error {
			taskCount++
			return nil
		})
		return nil
	})
	if err != nil {
		return -1, err
	}

	return taskCount, nil

}

func (t *TaskStore) CreateBucket() error {
	return t.Db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte(t.Bucket))
		if err != nil {
			return fmt.Errorf("create bucket %s: %s", t.Bucket, err)
		}
		return nil
	})

}

func (t *TaskStore) Put(key string, value *task.Task) error {
	return t.Db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(t.Bucket))

		buf, err := json.Marshal(value)
		if err != nil {
			return err
		}

		err = b.Put([]byte(key), buf)
		if err != nil {
			return err
		}
		return nil
	})
}

func (t *TaskStore) Get(key string) (*task.Task, error) {
	var task task.Task
	err := t.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(t.Bucket))
		t := b.Get([]byte(key))
		if t == nil {
			return fmt.Errorf("task %v not found", key)
		}
		err := json.Unmarshal(t, &task)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &task, nil

}

func (t *TaskStore) List() ([]*task.Task, error) {
	var tasks []*task.Task
	err := t.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(t.Bucket))
		b.ForEach(func(k, v []byte) error {
			var task task.Task
			err := json.Unmarshal(v, &task)
			if err != nil {
				return err
			}
			tasks = append(tasks, &task)
			return nil
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	return tasks, nil
}

type EventStore struct {
	DbFile   string
	FileMode os.FileMode
	Db       *bolt.DB
	Bucket   string
}

func NewEventStore(file string, mode os.FileMode, bucket string) (*EventStore, error) {
	db, err := bolt.Open(file, mode, nil)
	if err != nil {
		return nil, fmt.Errorf("unable to open %v", file)
	}
	e := EventStore{
		DbFile:   file,
		FileMode: mode,
		Db:       db,
		Bucket:   bucket,
	}

	err = e.CreateBucket()
	if err != nil {
		log.Printf("bucket already exists, will use it instead of creating new one")
	}

	return &e, nil
}

func (e *EventStore) Close() {
	e.Db.Close()
}

func (e *EventStore) CreateBucket() error {
	return e.Db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte(e.Bucket))
		if err != nil {
			return fmt.Errorf("create bucket %s: %s", e.Bucket, err)
		}
		return nil
	})
}
func (e *EventStore) Count() (int, error) {
	eventCount := 0
	err := e.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(e.Bucket))
		b.ForEach(func(k, v []byte) error {
			eventCount++
			return nil
		})
		return nil
	})
	if err != nil {
		return -1, err
	}

	return eventCount, nil
}

func (e *EventStore) Put(key string, value *task.TaskEvent) error {
	return e.Db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(e.Bucket))

		buf, err := json.Marshal(value)
		if err != nil {
			return err
		}

		err = b.Put([]byte(key), buf)
		if err != nil {
			log.Printf("unable to save item %s", key)
			return err
		}
		return nil
	})
}

func (e *EventStore) Get(key string) (*task.TaskEvent, error) {
	var event task.TaskEvent
	err := e.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(e.Bucket))
		t := b.Get([]byte(key))
		if t == nil {
			return fmt.Errorf("event %v not found", key)
		}
		err := json.Unmarshal(t, &event)
		if err != nil {
			return err
		}
		return nil
	})

	if err != nil {
		return nil, err
	}
	return &event, nil
}

func (e *EventStore) List() ([]*task.TaskEvent, error) {
	var events []*task.TaskEvent
	err := e.Db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(e.Bucket))
		b.ForEach(func(k, v []byte) error {
			var event task.TaskEvent
			err := json.Unmarshal(v, &event)
			if err != nil {
				return err
			}
			events = append(events, &event)
			return nil
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	return events, nil
}
