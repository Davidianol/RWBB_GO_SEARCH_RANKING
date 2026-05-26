package antifraud

import "time"

// SetRequestLifeTime -- переопределяет TTL для request_id в тестах.
func SetRequestLifeTime(d time.Duration) { requestLifeTime = d }

// SetActorQueryLifeTime -- переопределяет TTL для actor+key в тестах.
func SetActorQueryLifeTime(d time.Duration) { actorQueryLifeTime = d }
