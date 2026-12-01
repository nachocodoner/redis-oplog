import { Meteor } from "meteor/meteor";
import { Random } from "meteor/random";
import { _ } from "meteor/underscore";
import debug from "../debug";
import { RedisPipe, Events } from "../constants";
import getFieldsOfInterestFromAll from "./lib/getFieldsOfInterestFromAll";
import Config from "../config";
import OptimisticInvocation from "../mongo/OptimisticInvocation";
import reload from "../processors/actions/reload";

// Bound simultaneous recovery reads when many publications share a listener.
const MAX_CONCURRENT_RELOADS = 4;

export class RedisSubscriptionManager {
  init({ concurrentObserverRecovery = Config.concurrentObserverRecovery } = {}) {
    if (this.isInitialized) {
      return;
    }
    this.uid = Random.id();
    this.queue = new Meteor._AsynchronousQueue();
    this.store = {}; // {channel: [RedisSubscribers]}
    this.channelHandlers = {}; // {channel: {handler, subscribed}}
    this.starting = new Map(); // subscriber -> notifications received during its initial query

    this.concurrentObserverRecovery = concurrentObserverRecovery === true;
    this.pending = new Map(); // subscriber -> latest ordered store update
    this.observerWork = new Meteor.EnvironmentVariable();
    this.optimisticDeliveries = new Set();
    this.activeReloads = 0;
    this.waitingReloads = [];
    this.recoveries = new Map();
    this.isInitialized = true;
  }

  /**
   * Returns all RedisSubscribers regardless of channel
   */
  getAllRedisSubscribers() {
    let redisSubscribers = [];
    for (let channel in this.store) {
      this.store[channel].forEach((_redisSubscriber) =>
        redisSubscribers.push(_redisSubscriber)
      );
    }

    return redisSubscribers;
  }

  async reloadSubscribers() {
    const subscribers = new Set(this.getAllRedisSubscribers());
    await Promise.all(Array.from(subscribers, (subscriber) => this.recover(subscriber)));
  }

  recover(subscriber) {
    const current = this.recoveries.get(subscriber);
    if (current) {
      // A later ready event needs a snapshot taken after that resubscription.
      current.again = true;
      current.wake?.();
      return current.done;
    }
    const recovery = { again: false };
    this.recoveries.set(subscriber, recovery);
    recovery.done = this.recoverUntilCurrent(subscriber, recovery);
    return recovery.done;
  }

  isAttached(subscriber) {
    return subscriber.channels.some(channel => this.store[channel]?.includes(subscriber));
  }

  async refresh(subscriber) {
    if (this.activeReloads < MAX_CONCURRENT_RELOADS) {
      this.activeReloads++;
    } else {
      await new Promise(resolve => this.waitingReloads.push(resolve));
    }
    try {
      if (this.isAttached(subscriber)) {
        await this.withObserverWork(() => reload(subscriber.observableCollection));
      }
    } finally {
      const next = this.waitingReloads.shift();
      if (next) next();
      else this.activeReloads--;
    }
  }

  async recoverUntilCurrent(subscriber, recovery) {
    try {
      do {
        recovery.again = false;
        try {
          const backlog = this.starting.get(subscriber);
          if (backlog) {
            // Before SUBSCRIBE completes, the initial Mongo read is still ahead.
            if (subscriber.observableCollection.__isInitialized) {
              backlog.push(() => this.refresh(subscriber));
              await subscriber.ready;
            }
          } else {
            await this.queueSnapshot(subscriber, () => this.refresh(subscriber));
          }
        } catch (error) {
          if (!this.isAttached(subscriber)) return;
          Meteor._debug("Redis Oplog could not refresh an observer, retrying", error);
          await new Promise(resolve => {
            const timer = setTimeout(resolve, Config.retryIntervalMs);
            recovery.wake = () => { clearTimeout(timer); resolve(); };
          });
          delete recovery.wake;
          recovery.again = true;
        }
      } while (recovery.again && this.isAttached(subscriber));
    } finally {
      this.recoveries.delete(subscriber);
    }
  }

  finishInitialization(subscriber) {
    const backlog = this.starting.get(subscriber);
    this.starting.delete(subscriber);
    return this.queueSnapshot(subscriber, async () => {
      for (const apply of backlog) await apply();
    });
  }

  queueSnapshot(subscriber, apply) {
    const preceding = [];
    for (const delivery of this.optimisticDeliveries) {
      if (delivery.subscribers.includes(subscriber)) preceding.push(delivery.done);
    }
    if (!this.concurrentObserverRecovery) {
      const previous = this.pending.get(subscriber);
      if (previous) preceding.push(previous.promise);
      // Wait for earlier local writes outside the FIFO so that unrelated
      // notifications can still run before the snapshot starts.
      const run = () => this.queue.runTask(apply);
      const snapshot = preceding.length ? Promise.allSettled(preceding).then(run) : run();
      return this.track([subscriber], snapshot, false);
    }
    return this.schedule([subscriber], preceding.length
      ? () => Promise.allSettled(preceding).then(apply)
      : apply, false);
  }

  // Record the work at receipt, before any Mongo read. A subscriber listening
  // on several channels has one ordering boundary across all of them.
  schedule(subscribers, apply, onListenerQueue) {
    const preceding = new Set();
    for (const subscriber of subscribers) {
      const last = this.pending.get(subscriber);
      if (last) {
        preceding.add(last.promise);
        if (!last.onListenerQueue) onListenerQueue = false;
      }
    }

    // Regular Redis traffic already has FIFO ordering on the listener queue.
    // A snapshot or a delivery behind one waits only for conflicting work.
    let promise;
    if (onListenerQueue) {
      promise = this.queue.runTask(Meteor.bindEnvironment(apply, error => { throw error; }));
    } else if (preceding.size) promise = Promise.allSettled(preceding).then(apply);
    else promise = Promise.resolve().then(apply);
    return this.track(subscribers, promise, onListenerQueue);
  }

  async track(subscribers, promise, onListenerQueue) {
    const work = { promise, onListenerQueue };
    for (const subscriber of subscribers) this.pending.set(subscriber, work);
    try {
      await promise;
    } finally {
      for (const subscriber of subscribers) {
        if (this.pending.get(subscriber) === work) this.pending.delete(subscriber);
      }
    }
  }

  /**
   * @param redisSubscriber
   * @param readInitial
   */
  async attach(redisSubscriber, readInitial) {
    this.starting.set(redisSubscriber, []);
    const acknowledgements = [];
    try {
      for (const channel of redisSubscriber.channels) {
        if (!this.store[channel]) this.initializeChannel(channel);
        this.store[channel].push(redisSubscriber);
        acknowledgements.push(this.channelHandlers[channel].subscribed);
      }
      // Neither the broker wait nor the Mongo read holds up existing observers.
      await Promise.all(acknowledgements);
      await readInitial();
      await this.finishInitialization(redisSubscriber);
    } catch (error) {
      this.starting.delete(redisSubscriber);
      this.detach(redisSubscriber);
      throw error;
    }
  }

  /**
   * @param redisSubscriber
   */
  detach(redisSubscriber) {
    this.recoveries.get(redisSubscriber)?.wake?.();
    _.each(redisSubscriber.channels, (channel) => {
      if (!this.store[channel]) {
        return debug(
          "[RedisSubscriptionManager] Trying to detach a subscriber on a non existent channels."
        );
      } else {
        this.store[channel] = _.without(this.store[channel], redisSubscriber);

        if (this.store[channel].length === 0) {
          this.destroyChannel(channel);
        }
      }
    });
  }

  /**
   * @param channel
   */
  initializeChannel(channel) {
    debug(`[RedisSubscriptionManager] Subscribing to channel: ${channel}`);

    // create the handler for this channel
    const handler = (message) => {
      this.process(channel, message, true).catch(error =>
        Meteor._debug("Redis Oplog could not deliver a notification", error)
      );
    };

    this.store[channel] = [];

    const { pubSubManager } = Config;
    this.channelHandlers[channel] = {
      handler,
      subscribed: pubSubManager.subscribe(channel, handler),
    };
  }

  /**
   * @param channel
   */
  destroyChannel(channel) {
    debug(`[RedisSubscriptionManager] Unsubscribing from channel: ${channel}`);

    const { pubSubManager } = Config;
    pubSubManager.unsubscribe(channel, this.channelHandlers[channel].handler);

    delete this.store[channel];
    delete this.channelHandlers[channel];
  }

  mustQueueOptimisticWrite(subscribers) {
    // Snapshots and the deliveries queued behind them run outside the ordinary
    // notification FIFO in concurrent mode. Serial snapshots use the same flag.
    return subscribers.some(subscriber => this.pending.get(subscriber)?.onListenerQueue === false);
  }

  /**
   * @param channel
   * @param data
   * @param [fromRedis=false]
   */
  async process(channel, data, fromRedis) {
    // A read hook can await a local mutation while its own notification or
    // snapshot still holds the observer. Queue the mutation in arrival order
    // and let the hook return so that the observer can finish both updates.
    if (!fromRedis && this.observerWork.get()?.active && this.mustQueueOptimisticWrite(this.store[channel] || [])) {
      this.processMessage(channel, data, false).catch(error =>
        Meteor._debug("Redis Oplog could not deliver a nested optimistic notification", error)
      );
      return;
    }
    return this.processMessage(channel, data, fromRedis);
  }

  async processMessage(channel, data, fromRedis) {
    // messages from redis that contain our uid were handled
    // optimistically, so we can drop them.
    if (fromRedis && data[RedisPipe.UID] === this.uid) {
      return;
    }

    while (!fromRedis && !this.concurrentObserverRecovery && this.pending.size) {
      const snapshots = (this.store[channel] || [])
        .map(subscriber => this.pending.get(subscriber)?.promise).filter(Boolean);
      if (!snapshots.length) break;
      await Promise.allSettled(snapshots);
    }

    let subscribers = this.store[channel]?.slice();
    if (!subscribers) return;

    debug(
      `[RedisSubscriptionManager] Received ${
        data[RedisPipe.SYNTHETIC] ? "synthetic " : ""
      }event: "${data[RedisPipe.EVENT]}" to "${channel}"`
    );

    if (this.starting.size) {
      subscribers = subscribers.filter((subscriber) => {
        const pending = this.starting.get(subscriber);
        if (!pending) return true;
        pending.push(() => this.deliver([subscriber], data));
        return false;
      });
    }
    if (!subscribers.length) return;
    if (fromRedis) {
      const apply = () => this.deliver(subscribers, data);
      if (this.concurrentObserverRecovery) return this.schedule(subscribers, apply, true);
      return this.queue.runTask(Meteor.bindEnvironment(apply, error => { throw error; }));
    }

    const callbacks = [];
    const apply = () => OptimisticInvocation.withValue(callbacks, () => this.deliver(subscribers, data));
    let delivery;
    try {
      if (this.mustQueueOptimisticWrite(subscribers)) {
        await this.schedule(subscribers, apply, false);
      } else {
        // A collection hook handling a regular notification may await a local write.
        // Track that write for future snapshots without waiting on the hook itself.
        delivery = { subscribers, done: Promise.resolve().then(apply) };
        this.optimisticDeliveries.add(delivery);
        await delivery.done;
      }
    } finally {
      if (delivery) this.optimisticDeliveries.delete(delivery);
      // Application callbacks may themselves wait for recovery.
      await Promise.all(callbacks);
    }
  }

  async withObserverWork(apply) {
    const work = { active: true };
    try {
      return await this.observerWork.withValue(work, apply);
    } finally {
      // A timer created by a hook can outlive the work that created it.
      work.active = false;
    }
  }

  deliver(subscribers, data) {
    return this.withObserverWork(() => this.applyNotification(subscribers, data));
  }

  async applyNotification(subscribers, data) {
    if (!data[RedisPipe.SYNTHETIC]) {
      const collection = subscribers[0].observableCollection.collection;

      let doc;
      if (data[RedisPipe.EVENT] === Events.REMOVE) {
        doc = data[RedisPipe.DOC];
      } else {
        doc = await this.getDoc(collection, subscribers, data);
      }

      // if by any chance it was deleted after it got dispatched
      // doc will be undefined
      if (!doc) {
        return;
      }

      for (const redisSubscriber of subscribers) {
        try {
          await redisSubscriber.process(
            data[RedisPipe.EVENT],
            doc,
            data[RedisPipe.REPLACEMENT] ? undefined : data[RedisPipe.FIELDS]
          );
        } catch (e) {
          debug(
            `[RedisSubscriptionManager] Exception while processing event: ${e.toString()}`
          );
        }
      }
    } else {
      for (const redisSubscriber of subscribers) {
        try {
          await redisSubscriber.processSynthetic(
            data[RedisPipe.EVENT],
            data[RedisPipe.DOC],
            data[RedisPipe.MODIFIER],
            data[RedisPipe.MODIFIED_TOP_LEVEL_FIELDS]
          );
        } catch (e) {
          debug(
            `[RedisSubscriptionManager] Exception while processing synthetic event: ${e.toString()}`
          );
        }
      }
    }
  }

  /**
   * @param collection
   * @param subscribers
   * @param data
   */
  async getDoc(collection, subscribers, data) {
    let doc = data[RedisPipe.DOC];

    if (
      collection._redisOplog &&
      !collection._redisOplog.protectAgainstRaceConditions
    ) {
      // If there's no protection against race conditions
      // It means we have received the full doc in doc

      return doc;
    }

    const fieldsOfInterest = getFieldsOfInterestFromAll(subscribers);

    if (fieldsOfInterest === true) {
      doc = await collection.findOneAsync(doc._id);
    } else {
      doc = await collection.findOneAsync(doc._id, {
        fields: fieldsOfInterest,
      });
    }

    return doc;
  }
}

export default new RedisSubscriptionManager();
