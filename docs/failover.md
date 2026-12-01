## Listener events

Configure listener callbacks through `Config.redisExtras.events`. The package supports `connect`, `reconnecting`, `error` and `end`.

`connect` runs after node-redis reports ready and Redis Oplog has finished reconciling active observers from MongoDB. With the default node-redis 3 resubscription behavior, the broker has acknowledged the remembered subscriptions at that point. This callback can run later than in 3.0.1. A socket that disconnects before reaching ready does not produce a package connect callback. For the underlying socket event, attach a listener to `getRedisListener().on("connect", handler)` after package initialization.

```js
import { Config } from 'meteor/cultofcoders:redis-oplog';

Object.assign(Config.redisExtras.events, {
    reconnecting({ delay, attempt }) {
        console.log('Redis listener retry', attempt, delay);
    },
    connect() {
        console.log('Redis listener ready and observers refreshed');
    },
});
```

### Concurrent observer recovery

`concurrentObserverRecovery` defaults to `false`. Each listener refreshes one observer at a time on its ordered queue. Enable concurrency when a slow MongoDB read during reconnect delays time-sensitive updates on an independent publication. For example, a chat badge on its own channel can update while a dashboard publication reloads a large result set.

To enable it at startup, add the option to the server's Meteor settings.

```json
{
  "redisOplog": {
    "concurrentObserverRecovery": true
  }
}
```

For applications that initialize the package in code, pass `concurrentObserverRecovery: true` alongside the existing options in `RedisOplog.init`. Omit the option or set it to `false` at startup to use serial recovery.

Each listener can run up to four recovery reads at once. If several Meteor processes reconnect together, their reads add up. Keep serial recovery when MongoDB has little spare capacity during reconnects or when application side effects depend on the relative callback order across observers. With concurrency enabled, an independent observer can deliver first even if its notification arrived later.

Both modes coordinate an observer's snapshot with live notifications and optimistic writes across its channels. If a collection read hook awaits an optimistic mutation whose local notification must queue behind observer work, the mutation can return to the hook after the Mongo write. The observer delivers the queued change once the earlier work finishes. The configured `connect` hook waits for all active observers to finish recovery in either mode.

If an established observer's Mongo read fails during recovery, the listener continues refreshing other observers. It retries the failed observer after `retryIntervalMs` while the observer remains attached. The configured connect hook waits for recovery to finish.

## Observer startup

An observer that opens a new Redis channel waits for its SUBSCRIBE acknowledgement before reading MongoDB. An unavailable broker can therefore delay subscription readiness, and a rejected subscription command fails the observation. Equivalent queries share startup. Notifications received during the initial read are applied in order as the observer becomes live. With concurrent recovery enabled, independent observers can also deliver during this replay. Ordinary Redis deliveries use the listener queue when no startup replay or recovery snapshot is pending for their observers.

Redis Pub/Sub has no replay. Reconciliation can restore changes persisted in MongoDB. A synthetic notification sent while the listener was offline can be lost. Keep automatic resubscription enabled for this recovery behavior.

## Notes

Since we have the logic of refreshing an observable collection, we can make it so it falls back to polling.
But polling is very dangerous and very expensive, so we should avoid it at all costs, however
this could be implemented and customized per collection, but honestly, your redis-server needs to have
high-availability, since it's a core component of your app.
