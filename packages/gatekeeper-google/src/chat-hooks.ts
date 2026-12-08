// Google Chat new-message hooks: a Workspace Events subscription per (Google account, space),
// delivered through Pub/Sub push to `POST {BASE_URL}/pubsub`.
//
// `ChatSpace.subscribeNewMessages()` runs in the connection's facet, which mints a persistent stub
// to itself for delivery (an entry's `reply()` queues an action in the facet's storage, so the
// facet must build it) and binds a `ChatHookController` carrying that stub in its props. The
// controller is a loopback entrypoint rather than the facet because removing a connection deletes
// the facet in the same turn as it fires the unawaited `disable()`, which therefore only reaches a
// controller living outside the facet.
//
// One `ChatHookDriver` per space holds its enabled hooks and subscriptions, collapses duplicate
// pushes, and retries failed deliveries from its alarm.
//
// A Chat bot connection's hook (one whose registration carries `app`) has no subscription: the
// driver queues for it the messages the Chat app's endpoint hands to ingestAppMessage() that are
// addressed to its gadget, and never what Pub/Sub pushes.

import { DurableObject, RpcTarget, WorkerEntrypoint, type RpcStub } from "cloudflare:workers";
import { validateRpc } from "capnweb-validate";
import { HookRegistry, type HookCapabilities, type HookDelivery } from "@gadgets/gatekeeper-kit/hook-registry";
import { SingleFlight } from "@gadgets/gatekeeper-kit/single-flight";
import type { HookController, HookInitiator, HookTargetMetadata } from "@gadgets/workshop-shared/gatekeeper";
import { fetchWithAuthRetry, type AccessTokenProvider } from "./auth-retry";
import {
  ChatApi, ChatApiError, DeletedChatMessageError, chatApiFailure, type ChatMessageRaw, type ChatSpaceRaw, type ChatUserRaw,
} from "./chat-api";
import { addresseeList, resolveAddressee } from "./chat-addressing";
import { chatAppConfigured, chatAppTokens, type ChatAppEnv } from "./chat-app";
import type { ChatMessageHook } from "./chat-types";
import { obsContext } from "./observability";
import type { PushHooksEnv } from "./pubsub-push";

const logger = obsContext.createLogger({ component: "gatekeeper.google.chat-hooks", vendorId: "google" });

type Env = Cloudflare.Env & PushHooksEnv & ChatAppEnv;

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;

export type ChatMessageHookTarget = RpcTarget & ChatMessageHook;

/** Where a hook delivers, sealed into its delivery stub by the facet's `ctx.restore()`. */
export type ChatHookParams = { spaceName: string; threadName?: string };

/** A queued message, with the question it was addressed with when something addressed it to the hook. */
export type ChatHookMessage = ChatMessageRaw & { prompt?: string };

/** What a hook's delivery stub reaches: the connection's facet, narrowed to delivering. */
export type ChatHookDelivery = HookDelivery<ChatMessageHookTarget, ChatHookMessage>;

/** Everything a hook needs once enabled, captured when the facet binds it. */
export type ChatHookProps = ChatHookParams & {
  key: string;
  /** `users/{id}`: the Google account the facet has pinned. */
  authority: string;
  userObjectId: string;
  /** Also deliver what the account writes in Google Chat (see `ChatSubscribeOptions`). */
  includeOwnMessages?: boolean;
  /**
   * Set for a Chat bot connection's hook: the connection, which outlives its hooks' keys, and
   * what its gadget is addressed by and signs its replies with. `dm` when the conversation is its
   * owner's direct message with the app, which they never leave.
   */
  app?: { connectionId: string; slug: string; displayName: string; dm?: boolean };
  delivery: RpcStub<ChatHookDelivery>;
};

@validateRpc()
export class ChatHookController extends WorkerEntrypoint<Env, ChatHookProps>
    implements HookController<ChatMessageHookTarget> {
  async enable(initiator: Fetcher<HookInitiator<ChatMessageHookTarget>>,
               _target: HookTargetMetadata): Promise<void> {
    const { key, delivery, ...registration } = this.ctx.props;
    await this.#driver().register(key, registration, {
      // @ts-expect-error Worker RPC's mapped types can't relate a stub taking an ApprovalQueue to itself.
      delivery,
      initiator,
    });
  }

  async disable(): Promise<void> {
    await this.#driver().unregister(this.ctx.props.key);
  }

  #driver() {
    return this.ctx.exports.ChatHookDriver.getByName(this.ctx.props.spaceName);
  }
}

// ── Driver ──────────────────────────────────────────────────────────

/** A subscription that includes resource data lives at most 4 hours. */
const RENEW_INTERVAL_MS = 3 * HOUR_MS;
/** Leaves several retries of a failed renewal within the hour before the subscription lapses. */
const RENEW_RETRY_MS = 15 * MINUTE_MS;
/**
 * How often each account with hooks here is asked again whether it knows of this driver: hooks its
 * disconnect failed to drop stay until then, when it answers no.
 */
const TRACKING_RECHECK_MS = 24 * HOUR_MS;

type Registration = Omit<ChatHookProps, "key" | "delivery"> & {
  /**
   * Minted for each registering of a Chat bot hook. Turning a hook off and on again registers it
   * under the same key, so this tells a check begun before that which registration it was about.
   */
  generation?: string;
};
type Capabilities = HookCapabilities<ChatMessageHookTarget, ChatHookMessage>;
type Subscription = { name: string; expireTime: number; renewAt: number };

const subscriptionKey = (authority: string) => `sub:${authority}`;
/** When the account last confirmed it knows this driver holds hooks of its (see UserAccount.trackHookDriver()). */
const trackedKey = (userObjectId: string) => `tracked:${userObjectId}`;
/** Set when a disconnected account's hooks are dropped, so that an enable it was making is refused. */
const forgottenKey = (userObjectId: string) => `forgotten:${userObjectId}`;

const DISCONNECTED = "This Google account has been disconnected.";
export const ANOTHER_OWNER = "Someone else's gadget already answers as the Cloudflare OS app in this conversation. " +
  "Only one person's gadgets can answer in a conversation.";

// What the Chat app writes itself.
const HELLO = "Hi, I'm Cloudflare OS. No gadget is connected to this conversation yet. " +
  "To connect one, open a gadget's Connections in Cloudflare OS, add \"Google Chat Bot\", and turn on its hook.";
const NOT_CONNECTED = "No gadget is connected to this conversation yet. " +
  "To connect one, open a gadget's Connections in Cloudflare OS, add \"Google Chat Bot\", and turn on its hook.";
const ADDRESSEE_FOOTER = "Mention me and start your message with one of these.";
const NO_REPLY_YET = "No reply yet.";
const NO_ANSWER = "No answer is coming for this question.";

/**
 * How long a yes, that a hook's owner is still in the conversation, is trusted: a burst of
 * questions, and delivering each, asks Google once, and a person who leaves can still prompt
 * their gadget for at most this long.
 */
const OWNER_CHECK_TTL_MS = 10_000;
const MEMBERSHIP_CHECK_EXPIRED = "Chat membership check expired.";
/** An answer to a check begun before the owner's hooks here changed, or the app was removed. */
const MEMBERSHIP_CHECK_RESET = "Chat membership check reset.";
/**
 * Set while no check with the app's own access has found the app in the conversation since its
 * first gadget here was enabled, or since the app was removed from it.
 */
const APP_CHECK_REQUIRED = "appCheckRequired";

/**
 * The gadget a thread's addressed messages last went to, which its bare mentions follow, and when
 * Google says the message that routed it was written, so that a late event does not route it back.
 */
type Route = { connectionId: string; at: number; messageTime?: number };
const ROUTE = "route:";
const routeKey = (threadName: string) => `${ROUTE}${threadName}`;
/** How long a thread's route outlives the last message routed by it. */
const ROUTE_TTL_MS = 7 * 24 * HOUR_MS;

/** How long a question waits before its asker is told there is no reply yet. */
const NOTE_DELAY_MS = 60_000;
/** How long after that a question still unanswered is closed, telling its asker no answer is coming. */
const NOTE_TTL_MS = 24 * HOUR_MS;
/** At most this many notes are written to Google in one alarm; the rest are due at once after it. */
const MAX_NOTES_PER_SWEEP = 10;
/** How long one alarm's writes of notes may take before they are given up on, to be tried again. */
const NOTE_SWEEP_BUDGET_MS = 10_000;
/**
 * How long an answer, a denial or a send's withdrawal waits for its notes to be settled before
 * returning, leaving the rest to the alarm.
 */
const INLINE_SETTLE_BUDGET_MS = 5_000;
/** How long a settled note's write to Google is tried again before the note is given up on. */
const SETTLE_TTL_MS = HOUR_MS;
/**
 * A question queued for a gadget, under `note:{messageName}`, sent at `messageTime` when Google
 * said and queued NOTE_DELAY_MS before `dueAt`. Its asker (alone, outside a DM) is told
 * NO_REPLY_YET at `dueAt`, a note `posted` names. It is settled at `settledAt` by an `outcome`:
 * - "answered": a reply was sent, so that note is deleted;
 * - "declined": a reply was denied, or none came NOTE_TTL_MS after `dueAt`, so the asker is told
 *   NO_ANSWER;
 * - "uncertain": a reply denied after an attempt to send it is looked for as `checkMessageName`,
 *   which decides between the two.
 * The row stays until Google has taken what settles it, which a failure tries again at `retryAt`,
 * for SETTLE_TTL_MS.
 */
type Note = {
  spaceName: string; connectionId: string; asker: string; threadName?: string; dm: boolean;
  messageTime?: number; dueAt: number; retryAt?: number; posted?: string;
  outcome?: "answered" | "declined" | "uncertain"; settledAt?: number; checkMessageName?: string;
};
const NOTE = "note:";
const noteKey = (messageName: string) => `${NOTE}${messageName}`;

/** When a note next needs a write to Google: posting it, settling it, or closing it a day on. */
function noteDueAt(note: Note): number {
  const closesAt = note.dueAt + NOTE_TTL_MS;
  if (note.outcome !== undefined) {
    const givenUpAt = (note.settledAt ?? closesAt) + SETTLE_TTL_MS;
    return Math.min(note.retryAt ?? givenUpAt, givenUpAt);
  }
  // Posted, and waiting for its answer.
  if (note.posted !== undefined) return closesAt;
  return Math.min(note.retryAt ?? note.dueAt, closesAt);
}
/** When a message the Chat app was sent was queued for a gadget, so that a resend of it is not routed again. */
const seenKey = (messageName: string) => `seen:${messageName}`;
/** How long a routed message's resends are recognized, as long as the queue collapses duplicates. */
const SEEN_TTL_MS = 24 * HOUR_MS;
/**
 * The `seen:` rows by when they were written, under `seenAt:{time}:{messageName}` with the time
 * zero-padded to sort, so the alarm finds the expired ones without reading the rest (as the
 * delivery queue's indexes do).
 */
const SEEN_AT = "seenAt:";
const TIME_DIGITS = 15;
const seenAtKey = (time: number, messageName: string) =>
  `${SEEN_AT}${String(time).padStart(TIME_DIGITS, "0")}:${messageName}`;
const seenAtTime = (entry: string) => Number(entry.slice(SEEN_AT.length, SEEN_AT.length + TIME_DIGITS));
/** Bounds one alarm's work; one that hits it is followed at once by another. */
const MAX_SEEN_FORGOTTEN_PER_RUN = 500;
/** The `route:` rows by when they were written, under `routeAt:{time}:{threadName}`, as `seenAt:`. */
const ROUTE_AT = "routeAt:";
const routeAtKey = (time: number, threadName: string) =>
  `${ROUTE_AT}${String(time).padStart(TIME_DIGITS, "0")}:${threadName}`;
const routeAtTime = (entry: string) => Number(entry.slice(ROUTE_AT.length, ROUTE_AT.length + TIME_DIGITS));
/** Bounds one alarm's work; one that hits it is followed at once by another. */
const MAX_ROUTES_FORGOTTEN_PER_RUN = 500;

/**
 * `promise`, or `signal`'s reason once it aborts first. The promise runs on regardless, so its
 * failure after that is left handled.
 */
async function raceAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  signal.throwIfAborted();
  promise.catch(() => {});
  const aborted = Promise.withResolvers<never>();
  const onAbort = () => aborted.reject(signal.reason);
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    return await Promise.race([promise, aborted.promise]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

/**
 * Whether `sender` may prompt the gadget of `registration`. Any person in the conversation may;
 * a per-connection list of people would be checked here.
 */
function mayAsk(_registration: Registration, sender: ChatUserRaw): boolean {
  return sender.type === "HUMAN";
}

/** Whether the space's messages have threads (as `chatSpaceInfoFromRaw` decides). */
const threaded = (space: ChatSpaceRaw) =>
  space.spaceThreadingState === "THREADED_MESSAGES" || space.spaceThreadingState === "GROUPED_MESSAGES";

export class ChatHookDriver extends DurableObject<Env> {
  /** Subscription creations in flight, by account, which concurrent enables and renewals join. */
  #subscribing = new SingleFlight();
  /** The notes whose writes to Google are in flight (see #settle()). */
  #settling = new Set<string>();
  #hooks = new HookRegistry<ChatMessageHookTarget, ChatHookMessage, Registration>(
    this.ctx.storage.kv,
    () => {
      logger.warn("dropped a Chat message after repeated delivery failures", { event: "chat.hooks.delivery.dropped" });
    },
    registration => this.#mayDeliver(registration),
  );
  /**
   * By account, the number of the latest membership check begun, and the latest answer to arrive
   * with the number of the check it answered, when it arrived, and until when a yes is trusted: a
   * check answered late defers to a later one's answer, whichever way either went.
   */
  #ownerProbeSeq = new Map<string, number>();
  /** By account, the number their checks' last reset took: a check numbered below it began before. */
  #ownerProbeReset = new Map<string, number>();
  #ownerProbeResult = new Map<string, { seq: number; joined: boolean; at: number; expiresAt: number }>();
  /** Owners last found in this conversation, by account, until when that answer is trusted. */
  #ownersJoined = new Map<string, number>();
  /** Membership checks in flight, by account, which concurrent checks join, and when each began. */
  #ownerProbes = new SingleFlight<string>();
  #ownerProbeStartedAt = new Map<string, number>();

  async register(key: string, registration: Registration, capabilities: Capabilities): Promise<void> {
    await this.#track(registration.userObjectId, registration.spaceName);
    const { app } = registration;
    if (!app) {
      const subscription = this.ctx.storage.kv.get<Subscription>(subscriptionKey(registration.authority));
      if (!subscription || subscription.expireTime <= Date.now()) {
        await this.#subscribe(registration);
        // Disconnected meanwhile, when its hooks were dropped.
        if (this.ctx.storage.kv.get(forgottenKey(registration.userObjectId)) !== undefined) throw new Error(DISCONNECTED);
      }
    }
    // Another person's gadgets here are dropped first if they have left the conversation.
    if (app) {
      await this.appOwner(registration.userObjectId);
      // Disconnected meanwhile, when its hooks were dropped.
      if (this.ctx.storage.kv.get(forgottenKey(registration.userObjectId)) !== undefined) throw new Error(DISCONNECTED);
    }
    // Nothing from here to the registration awaits, so neither a disconnect nor the alarm, which
    // drops an expired subscription no hook uses, nor another enable can come between the checks
    // above and it.
    this.ctx.storage.transactionSync(() => {
      const appsBefore = this.#hooks.entries().filter(([, other]) => other.app).length;
      if (app) this.#admitApp(key, registration.userObjectId, app);
      this.#hooks.set(key, app ? { ...registration, generation: crypto.randomUUID() } : registration, capabilities);
      // The first gadget to answer in a conversation, or DM, takes nothing as showing the app there
      // until a check with the app's own access finds it.
      if (app && appsBefore === 0) this.ctx.storage.kv.put(APP_CHECK_REQUIRED, true);
    });
    if (app) this.#resetOwnerChecks(registration.authority);
    // A reused subscription's renewal may have come due while no hook used it.
    await this.#reschedule();
  }

  /**
   * Make room for a Chat bot hook: one person's gadgets answer in a conversation, each to its own
   * slug, and a connection binding its hook again replaces the hook it bound before.
   */
  #admitApp(key: string, userObjectId: string, app: NonNullable<Registration["app"]>): void {
    const others = this.#hooks.entries().filter(([otherKey, other]) => other.app && otherKey !== key);
    for (const [, other] of others) {
      if (other.app!.connectionId === app.connectionId) continue;
      if (other.userObjectId !== userObjectId) throw new Error(ANOTHER_OWNER);
      if (other.app!.slug === app.slug) {
        throw new Error(`Another gadget already answers to "${app.slug}:" in this conversation. ` +
          "Connect this one again with a different \"Show in Chat as\" name.");
      }
    }
    for (const [otherKey, other] of others) {
      if (other.app!.connectionId === app.connectionId) this.#hooks.remove(otherKey);
    }
  }

  /**
   * The account whose gadgets answer as the Chat app here, if any do. Asked on behalf of another
   * account, a check first drops the incumbent's gadgets if they have left the conversation, so
   * that a conversation is not held by someone who is no longer in it. Refuses an account
   * disconnected meanwhile.
   */
  async appOwner(forUserObjectId?: string): Promise<string | undefined> {
    const requireConnected = () => {
      if (forUserObjectId !== undefined && this.ctx.storage.kv.get(forgottenKey(forUserObjectId)) !== undefined) {
        throw new Error(DISCONNECTED);
      }
    };
    requireConnected();
    const incumbent = this.#hooks.entries().find(([, registration]) => registration.app)?.[1];
    if (!incumbent || forUserObjectId === undefined || incumbent.userObjectId === forUserObjectId ||
        incumbent.app!.dm || !chatAppConfigured(this.env)) {
      return incumbent?.userObjectId;
    }
    const registrations = this.#appRegistrations(incumbent.authority);
    try {
      // Asked afresh, so that another person is never held off by a yes the owner has outlived.
      if (!await this.#ownerJoined(incumbent.spaceName, incumbent.authority, true)) {
        this.#dropRegistrations(registrations);
      }
    } catch (error) {
      // A check overtaken by the incumbent's hooks being turned off has no hook left to answer for.
      if (this.#anyActive(registrations)) throw error;
    }
    requireConnected();
    // Read again, since the incumbent's hooks may have been disabled while the check awaited.
    return this.#hooks.entries().find(([, registration]) => registration.app)?.[1].userObjectId;
  }

  /**
   * Whether a queued message may still be delivered to a Chat bot hook: not once the deployment's
   * Chat app is switched off, nor once its owner has left the conversation, when their hooks here
   * are dropped, nor, in a DM, while the app removed from it is not found back there. A failed
   * membership check is retried with the delivery.
   */
  async #mayDeliver(registration: Registration): Promise<boolean> {
    const { app } = registration;
    if (!app) return true;
    if (!chatAppConfigured(this.env)) return false;
    if (app.dm && this.ctx.storage.kv.get<boolean>(APP_CHECK_REQUIRED) !== true) return true;
    const registrations = this.#appRegistrations(registration.authority);
    if (await this.#ownerJoined(registration.spaceName, registration.authority)) {
      // Unless the hook was disabled, or enabled again, or the app switched off, while that awaited.
      return chatAppConfigured(this.env) &&
        this.#hooks.entries().some(([, current]) => current.generation === registration.generation);
    }
    // A DM's hooks stay, to answer once the app is added back.
    if (!app.dm) this.#dropRegistrations(registrations);
    return false;
  }

  /** Whether any of the hooks listed before a check awaited is still the one registered. */
  #anyActive(registrations: readonly (readonly [key: string, generation: string | undefined])[]): boolean {
    const current = new Map(this.#hooks.entries());
    return registrations.some(([key, generation]) => current.get(key)?.generation === generation);
  }

  /** `authority`'s Chat bot hooks by key and generation, listed before a membership check of theirs awaits. */
  #appRegistrations(authority: string): [key: string, generation: string | undefined][] {
    return this.#hooks.entries().flatMap(([key, registration]) =>
      registration.app && registration.authority === authority ? [[key, registration.generation]] : []);
  }

  /**
   * Drop the Chat bot hooks of an owner found to have left the conversation, as listed before that
   * check: one enabled again while it awaited, as on joining again, is a new registration and stays.
   */
  #dropRegistrations(registrations: readonly (readonly [key: string, generation: string | undefined])[]): void {
    const current = new Map(this.#hooks.entries());
    let dropped = false;
    for (const [key, generation] of registrations) {
      const registration = current.get(key);
      if (!registration || registration.generation !== generation) continue;
      this.#hooks.remove(key);
      dropped = true;
    }
    if (dropped) {
      logger.info("dropped the Chat bot hooks of an owner no longer in the conversation", { event: "chat.app.owner.left" });
      this.#forgetAppCheckRequiredIfUnused();
    }
  }

  async unregister(key: string): Promise<void> {
    const registration = this.#hooks.entries().find(([otherKey]) => otherKey === key)?.[1];
    this.#hooks.remove(key);
    if (registration?.app) {
      this.#resetOwnerChecks(registration.authority);
      this.#forgetAppCheckRequiredIfUnused();
    }
  }

  /** Once no Chat bot hook is left here, no check of the app's is owed to anyone's. */
  #forgetAppCheckRequiredIfUnused(): void {
    const kv = this.ctx.storage.kv;
    if (kv.get(APP_CHECK_REQUIRED) !== undefined && !this.#hooks.entries().some(([, registration]) => registration.app)) {
      kv.delete(APP_CHECK_REQUIRED);
    }
  }

  /**
   * Drop the hooks of an account being disconnected (see UserAccount.revoke()). A subscription no
   * hook uses then lapses, as on disabling.
   */
  async forgetAccount(userObjectId: string): Promise<void> {
    this.ctx.storage.kv.put(forgottenKey(userObjectId), Date.now());
    for (const [key, registration] of this.#hooks.entries()) {
      // unregister() forgets their owner checks.
      if (registration.userObjectId === userObjectId) await this.unregister(key);
    }
    this.ctx.storage.kv.delete(trackedKey(userObjectId));
  }

  /** Queue the new messages a subscription reported for each hook of its account they match. */
  async ingest(subscriptionName: string, messages: ChatMessageRaw[]): Promise<void> {
    const authority = [...this.ctx.storage.kv.list<Subscription>({ prefix: "sub:" })]
      .find(([, subscription]) => subscription.name === subscriptionName)?.[0].slice("sub:".length);
    if (authority === undefined) return;
    const now = Date.now();
    for (const [key, registration] of this.#hooks.entries()) {
      // A Chat bot hook is told only what is addressed to its gadget (see ingestAppMessage()).
      if (registration.app || registration.authority !== authority) continue;
      for (const message of messages) {
        // Omit app-private messages as every other Chat read does.
        if (!message.name || message.privateMessageViewer) continue;
        // Deliver the account's own messages only to hooks that ask for them, and even then never
        // what it posts through a connection, such as hooks' replies: every send gives its message
        // a client-assigned name (see clientMessageId() in chat.ts), and nothing written in Google
        // Chat has one.
        if (message.sender?.name === authority &&
            (!registration.includeOwnMessages || message.clientAssignedMessageId !== undefined)) continue;
        if (registration.threadName !== undefined && message.thread?.name !== registration.threadName) continue;
        this.#hooks.enqueue(key, message.name, message, now);
      }
    }
    await this.#wakeBy(now);
  }

  /**
   * The Chat app was added to this conversation, at `eventTime` as the event reports it. Says
   * hello unless a gadget already answers here, as when the app is added back.
   */
  async greet(space: ChatSpaceRaw, eventTime?: string): Promise<void> {
    if (this.#hooks.entries().some(([, registration]) => registration.app)) return;
    await this.#say(space.name!, HELLO,
      { requestId: eventTime ? await requestIdFor(`hello:${space.name}:${eventTime}`) : undefined });
  }

  /**
   * A message that mentions the Chat app, or is sent to it directly, in this conversation: queue it
   * for the one gadget it is addressed to, or tell the asker alone which gadgets answer here. Anyone
   * can add the app to any conversation, so one with nothing connected stores nothing.
   */
  async ingestAppMessage({ space, message, user }: {
    space: ChatSpaceRaw; message: ChatMessageRaw; user?: ChatUserRaw;
  }): Promise<void> {
    // Only people may ask: never another app, nor a gadget posting as its owner through a
    // connection, which gives every message it sends a client-assigned name (chat.ts).
    if (user?.type !== "HUMAN" || !user.name || message.sender?.type === "BOT" ||
        message.clientAssignedMessageId !== undefined) return;
    const spaceName = space.name!;
    const asker = user.name;
    const dm = space.spaceType === "DIRECT_MESSAGE";
    const threadName = threaded(space) ? message.thread?.name : undefined;
    const viewer = dm ? undefined : asker;
    // One answer per message, however often Google sends it.
    const answer = async (text: string) => {
      await this.#say(spaceName, text, { threadName, viewer, requestId: await requestIdFor(`reply:${message.name}`) });
    };
    const kv = this.ctx.storage.kv;
    const seen = seenKey(message.name!);
    // Sent again after it was queued for a gadget, whom the thread's route may no longer name,
    // and which may no longer be enabled: its first delivery stands.
    if (kv.get(seen) !== undefined) return this.#wakeForQueue();
    const apps = this.#hooks.entries().filter(([, registration]) => registration.app);
    if (apps.length === 0) return answer(NOT_CONNECTED);
    const askable = apps.filter(([, registration]) => mayAsk(registration, user));
    if (askable.length === 0) return;
    // Every gadget here is one person's (see #admitApp()), who must still be in the conversation;
    // a DM with the app is theirs (see GoogleChatGatekeeperImpl's #requireAppSpace()).
    const owner = askable[0][1].authority;
    const messageTime = Date.parse(message.createTime ?? "");
    // A DM with the app is checked only once the app has been removed from it, until found back.
    if (!dm || kv.get<boolean>(APP_CHECK_REQUIRED) === true) {
      let registrations = this.#appRegistrations(owner);
      let joined: boolean;
      try {
        joined = this.#ownerAsked(owner, user.name, messageTime) || await this.#ownerJoined(spaceName, owner);
      } catch (error) {
        // Overtaken by another of the owner's hooks here changing, or the app's removal, a check
        // is asked once more while a hook it was for still answers; one turned off and on, never.
        if (!(error instanceof Error && error.message === MEMBERSHIP_CHECK_RESET) || !this.#anyActive(registrations)) {
          throw error;
        }
        registrations = this.#appRegistrations(owner);
        joined = await this.#ownerJoined(spaceName, owner);
      }
      // Read again, since the message may have been sent again while the owner check awaited.
      if (kv.get(seen) !== undefined) return this.#wakeForQueue();
      if (!joined) {
        // A DM's hooks stay, to answer once the app is added back.
        if (dm) return;
        this.#dropRegistrations(registrations);
        // A hook enabled again while the check awaited answers here, so it is not true that nothing
        // is connected; this message, asked of the hooks found gone, goes unanswered.
        if (this.#hooks.entries().some(([, registration]) => registration.app)) return;
        return answer(NOT_CONNECTED);
      }
    }
    // Read again, since hooks may have been enabled or disabled while the owner check awaited.
    // Nothing awaits from here to the queueing.
    const candidates = this.#hooks.entries().flatMap(([key, registration]) =>
      registration.app && registration.authority === owner && mayAsk(registration, user)
        ? [{ key, ...registration.app }] : []);
    if (candidates.length === 0) return;
    const now = Date.now();
    // A thread idle for ROUTE_TTL_MS has no gadget, though the alarm has not yet forgotten it.
    const routed = threadName === undefined ? undefined : kv.get<Route>(routeKey(threadName));
    const route = routed && routed.at > now - ROUTE_TTL_MS ? routed.connectionId : undefined;
    const addressee = resolveAddressee(message.argumentText ?? message.text ?? "", candidates, route);
    if (addressee.kind === "help") return answer(addresseeList("Gadgets in this conversation:", candidates, ADDRESSEE_FOOTER));
    if (addressee.kind === "ambiguous") return answer(addresseeList("Which gadget is this for?", candidates, ADDRESSEE_FOOTER));
    const { key, connectionId } = addressee.target;
    this.ctx.storage.transactionSync(() => {
      kv.put(seen, now);
      kv.put(seenAtKey(now, message.name!), true);
      // A question Google sends late still goes to the gadget it names, but routes its thread only
      // if no later-written message has, while that route lasts.
      const existing = threadName === undefined ? undefined : kv.get<Route>(routeKey(threadName));
      if (threadName !== undefined && (!existing || existing.at <= now - ROUTE_TTL_MS ||
          existing.messageTime === undefined || !Number.isFinite(messageTime) || messageTime >= existing.messageTime)) {
        if (existing) kv.delete(routeAtKey(existing.at, threadName));
        kv.put<Route>(routeKey(threadName),
          { connectionId, at: now, ...(Number.isFinite(messageTime) ? { messageTime } : {}) });
        kv.put(routeAtKey(now, threadName), true);
      }
      // A question resent once queued has its note already, which an answer may have deleted.
      if (this.#hooks.enqueue(key, message.name!, { ...message, prompt: addressee.prompt }, now)) {
        kv.put<Note>(noteKey(message.name!), {
          spaceName, connectionId, asker, ...(threadName !== undefined ? { threadName } : {}), dm,
          ...(Number.isFinite(messageTime) ? { messageTime } : {}), dueAt: now + NOTE_DELAY_MS,
        });
      }
    });
    await this.#wakeBy(now);
  }

  /** Make sure the alarm will deliver what is queued, as a resend finds it after a lost alarm write. */
  async #wakeForQueue(): Promise<void> {
    const due = this.#hooks.nextDue();
    if (due !== undefined) await this.#wakeBy(due);
  }

  /**
   * Whether this message, the owner's own and written within OWNER_CHECK_TTL_MS, shows them still
   * in the conversation, as Google sends a person's message only while they are in it. Not while a
   * check is in flight, nor once one found them gone at or after it was written, nor while a check
   * with the app's own access is owed (APP_CHECK_REQUIRED). Trusted then as a check answering yes
   * would be.
   */
  #ownerAsked(owner: string, asker: string, messageTime: number): boolean {
    const now = Date.now();
    const latest = this.#ownerProbeResult.get(owner);
    if (asker !== owner || !Number.isFinite(messageTime) || now - messageTime >= OWNER_CHECK_TTL_MS ||
        this.#ownerProbes.pending(owner) || (latest && !latest.joined && latest.at >= messageTime) ||
        this.ctx.storage.kv.get<boolean>(APP_CHECK_REQUIRED) === true) {
      return false;
    }
    // A clock ahead of ours earns no longer trust than a message written now.
    this.#ownersJoined.set(owner,
      Math.max(this.#ownersJoined.get(owner) ?? 0, Math.min(messageTime, now) + OWNER_CHECK_TTL_MS));
    return true;
  }

  /**
   * Whether `authority` is still in the conversation, trusting a yes for OWNER_CHECK_TTL_MS, and
   * joining a check already in flight. `fresh` asks Google again regardless, and a check begun
   * meanwhile joins it rather than an older one. `signal` aborts this caller's wait, not the
   * check, which others may have joined.
   */
  async #ownerJoined(spaceName: string, authority: string, fresh = false, signal?: AbortSignal): Promise<boolean> {
    if (!fresh && (this.#ownersJoined.get(authority) ?? 0) > Date.now()) return true;
    signal?.throwIfAborted();
    // A check begun OWNER_CHECK_TTL_MS ago could say yes only of a time no longer trusted.
    if (fresh || (this.#ownerProbes.pending(authority) &&
        Date.now() - (this.#ownerProbeStartedAt.get(authority) ?? 0) >= OWNER_CHECK_TTL_MS)) {
      this.#ownerProbes.forget(authority);
    }
    return raceAbort(this.#ownerProbes.run(authority, () => this.#probeOwner(spaceName, authority)), signal);
  }

  /** Budget for one sweep's writes to Google; tests can override it to abort on demand. */
  protected sweepBudget(): { signal: AbortSignal; dispose(): void } {
    const budget = new AbortController();
    const timer = setTimeout(
      () => budget.abort(new Error("The Chat app's notes took too long to write.")),
      NOTE_SWEEP_BUDGET_MS,
    );
    return { signal: budget.signal, dispose: () => clearTimeout(timer) };
  }

  /**
   * Budget for one check of whether a hook's owner is in the conversation; tests can override it
   * to abort on demand.
   */
  protected ownerProbeBudget(): { signal: AbortSignal; dispose(): void } {
    const timeout = new AbortController();
    const timer = setTimeout(
      () => timeout.abort(new DOMException("Chat membership check timed out.", "TimeoutError")),
      OWNER_CHECK_TTL_MS,
    );
    return { signal: timeout.signal, dispose: () => clearTimeout(timer) };
  }

  /**
   * Ask Google whether `authority` is in the conversation, giving up once ownerProbeBudget() runs
   * out so that a stalled request does not hold every caller that joined it. A yes that arrives once
   * it is no longer trusted, or an answer to a check begun before their hooks here changed or the
   * app was removed, throws, to be asked again, rather than saying yes or, wrongly, no.
   */
  async #probeOwner(spaceName: string, authority: string): Promise<boolean> {
    const seq = (this.#ownerProbeSeq.get(authority) ?? 0) + 1;
    this.#ownerProbeSeq.set(authority, seq);
    // A yes is trusted from when it was asked for, so a slow answer is trusted for no longer.
    const startedAt = Date.now();
    const expiresAt = startedAt + OWNER_CHECK_TTL_MS;
    this.#ownerProbeStartedAt.set(authority, startedAt);
    const timeout = this.ownerProbeBudget();
    let joined: boolean;
    try {
      // Raced as well as aborted, so that the token, retries and response are bounded too.
      joined = (await raceAbort(this.#appApi(timeout.signal).getMembership(spaceName, authority), timeout.signal))
        ?.state === "joined";
    } finally {
      timeout.dispose();
    }
    if (seq < (this.#ownerProbeReset.get(authority) ?? 0)) throw new Error(MEMBERSHIP_CHECK_RESET);
    const latest = this.#ownerProbeResult.get(authority);
    if (latest && seq < latest.seq) {
      if (!latest.joined) return false;
      if (Date.now() >= latest.expiresAt) throw new Error(MEMBERSHIP_CHECK_EXPIRED);
      return true;
    }
    this.#ownerProbeResult.set(authority, { seq, joined, at: Date.now(), expiresAt });
    if (!joined) {
      this.#ownersJoined.delete(authority);
      return false;
    }
    if (Date.now() >= expiresAt) throw new Error(MEMBERSHIP_CHECK_EXPIRED);
    // Asked with the app's own access, a yes shows the app is in the conversation.
    if (this.ctx.storage.kv.get(APP_CHECK_REQUIRED) !== undefined) this.ctx.storage.kv.delete(APP_CHECK_REQUIRED);
    // Trusted only when no later check is in flight, whose answer may yet be no.
    if (seq === this.#ownerProbeSeq.get(authority)) {
      this.#ownersJoined.set(authority, Math.max(this.#ownersJoined.get(authority) ?? 0, expiresAt));
    }
    return true;
  }

  /**
   * Forget what is known, or being asked, of whether `authority` is in the conversation, when their
   * hooks here change or the app leaves it, so that no check begun before answers for after. A
   * denial is kept, for #ownerAsked().
   */
  #resetOwnerChecks(authority: string): void {
    this.#ownerProbes.forget(authority);
    this.#ownerProbeStartedAt.delete(authority);
    this.#ownersJoined.delete(authority);
    const seq = (this.#ownerProbeSeq.get(authority) ?? 0) + 1;
    this.#ownerProbeSeq.set(authority, seq);
    this.#ownerProbeReset.set(authority, seq);
  }

  /**
   * The app was removed from the conversation: trust no earlier answer that its gadgets' owner is
   * in it, nor, until a check finds the app back, the owner's own question, nor a DM's delivery.
   * Their hooks stay, to answer again once the app is added back. Stores nothing where no gadget
   * answers.
   */
  async appRemoved(): Promise<void> {
    const apps = this.#hooks.entries().filter(([, registration]) => registration.app);
    if (apps.length === 0) return;
    for (const [, registration] of apps) this.#resetOwnerChecks(registration.authority);
    this.ctx.storage.kv.put(APP_CHECK_REQUIRED, true);
  }

  /**
   * A post of a Chat bot connection's in this conversation, queued at `before`, was sent at
   * `replyTime`, in `threadName` when a reply in a thread, replying to `messageId` when a reply to
   * one: the question it replies to is answered, or when it replies to none asked of the app, the
   * questions to it there asked before both; so their notes are deleted, or never posted, even
   * where a denial is still being told. Never throws.
   */
  async answered(connectionId: string, threadName?: string, replyTime?: number, before?: number,
                 messageId?: string): Promise<void> {
    await this.#settleInline(this.#settleNotes(connectionId, threadName,
      { outcome: "answered", replyTime, before, messageId }));
  }

  /**
   * A post of a Chat bot connection's in this conversation, queued at `before`, was denied, in
   * `threadName` when a reply in a thread, replying to `messageId` when a reply to one: the askers
   * of the questions it would have answered, as answered() picks them, are told no answer is
   * coming, in place of the note when one was posted. Never throws.
   */
  async declined(connectionId: string, threadName?: string, before?: number, messageId?: string): Promise<void> {
    await this.#settleInline(this.#settleNotes(connectionId, threadName, { outcome: "declined", before, messageId }));
  }

  /**
   * Like declined(), for a post an earlier attempt may have sent as `messageName`: the questions
   * are answered if Google has it, and declined if it has not; while Google cannot say, nothing is
   * told. Never throws.
   */
  async withdrawn(connectionId: string, threadName: string | undefined, messageName: string,
                  before: number, messageId?: string): Promise<void> {
    await this.#settleInline(this.#settleNotes(connectionId, threadName,
      { outcome: "uncertain", before, checkMessageName: messageName, messageId }));
  }

  /**
   * Record a settlement on the notes on questions to `connectionId` that a post in `threadName`
   * settles, answering with their keys. A reply to `messageId`, a question asked of the app,
   * settles that question's alone, if it is still waiting. Any other post settles those asked in
   * that thread, or outside any thread for a post outside one, and queued by `before`, when the
   * post was; an answer, only those sent before its `replyTime` too. An answer supersedes a denial
   * or withdrawal still being settled; a denial or withdrawal takes only unsettled questions.
   */
  #settleNotes(connectionId: string, threadName: string | undefined, settlement:
                 | { outcome: "answered"; replyTime?: number; before?: number; messageId?: string }
                 | { outcome: "declined" | "uncertain"; before?: number; checkMessageName?: string; messageId?: string },
  ): string[] {
    const kv = this.ctx.storage.kv;
    const now = Date.now();
    const { messageId } = settlement;
    const asked = messageId === undefined ? undefined : kv.get<Note>(noteKey(messageId));
    // A question's `seen:` row outlives its note, which an earlier reply may have settled.
    const toQuestion = asked !== undefined || (messageId !== undefined && kv.get(seenKey(messageId)) !== undefined);
    const candidates: [string, Note][] = toQuestion
      ? asked === undefined ? [] : [[noteKey(messageId!), asked]]
      : [...kv.list<Note>({ prefix: NOTE })].filter(([, note]) =>
          note.threadName === threadName &&
          !(settlement.before !== undefined && note.dueAt - NOTE_DELAY_MS > settlement.before) &&
          !(settlement.outcome === "answered" && settlement.replyTime !== undefined &&
            note.messageTime !== undefined && note.messageTime > settlement.replyTime));
    const notes = candidates.filter(([, note]) => note.connectionId === connectionId &&
      (settlement.outcome === "answered" ? note.outcome !== "answered" : note.outcome === undefined));
    const checkMessageName = settlement.outcome === "answered" ? undefined : settlement.checkMessageName;
    for (const [key, note] of notes) {
      kv.put<Note>(key, { ...note, outcome: settlement.outcome, settledAt: now, retryAt: now, checkMessageName });
    }
    return notes.map(([key]) => key);
  }

  /**
   * Settle the notes just recorded as settled, within INLINE_SETTLE_BUDGET_MS. The alarm is armed
   * first, so that it finishes what this leaves, or loses to an eviction.
   */
  async #settleInline(keys: readonly string[]): Promise<void> {
    if (keys.length === 0) return;
    await this.#wakeBy(Date.now());
    const budget = new AbortController();
    const timer = setTimeout(() => budget.abort(new Error("The Chat app's notes took too long to write.")),
      INLINE_SETTLE_BUDGET_MS);
    try {
      for (const key of keys) {
        if (budget.signal.aborted) break;
        await this.#settle(key, budget.signal);
      }
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Tell each asker whose question has waited NOTE_DELAY_MS that there is no reply yet, settle
   * notes whose earlier writes failed, close those NOTE_TTL_MS on, and forget routes unused for
   * ROUTE_TTL_MS. Writes to Google are bounded by MAX_NOTES_PER_SWEEP and NOTE_SWEEP_BUDGET_MS;
   * what is left stays due. Once the deployment switches the Chat app off, notes are dropped
   * unsaid. Never throws.
   */
  async #sweep(now: number): Promise<void> {
    const kv = this.ctx.storage.kv;
    // Read in full before deleting; a run that hits the limit leaves the rest due at once.
    const expired = [...kv.list<true>({
      prefix: ROUTE_AT, end: routeAtKey(now - ROUTE_TTL_MS + 1, ""), limit: MAX_ROUTES_FORGOTTEN_PER_RUN,
    })];
    for (const [entry] of expired) {
      const key = routeKey(entry.slice(ROUTE_AT.length + TIME_DIGITS + 1));
      // A message routed by the thread since moved its route on, under a later time.
      if (kv.get<Route>(key)?.at === routeAtTime(entry)) kv.delete(key);
      kv.delete(entry);
    }
    // Listed up front, and each read again in its turn: an answer handled while a write awaits may
    // have settled it.
    const keys = [...kv.list<Note>({ prefix: NOTE })].map(([key]) => key);
    if (!chatAppConfigured(this.env)) {
      for (const key of keys) kv.delete(key);
      return;
    }
    const budget = this.sweepBudget();
    try {
      let attempted = 0;
      for (const key of keys) {
        if (attempted >= MAX_NOTES_PER_SWEEP || budget.signal.aborted) break;
        const note = kv.get<Note>(key);
        // One being written already wakes the alarm itself when done (see #settle()).
        if (!note || noteDueAt(note) > now || this.#settling.has(key)) continue;
        attempted++;
        await this.#settle(key, budget.signal);
      }
    } finally {
      budget.dispose();
    }
  }

  /**
   * Make the note's due writes to Google, as #step() decides them, until it waits on something.
   * One run per note at a time: a settlement recorded while a write awaits is acted on by the run
   * that write belongs to, once it returns, which then wakes the alarm for whatever it left.
   * `signal` aborts the writes.
   */
  async #settle(key: string, signal?: AbortSignal): Promise<void> {
    if (this.#settling.has(key)) return;
    this.#settling.add(key);
    try {
      while (await this.#step(key, signal)) {
        // Stop once aborted: the note stays due, for the next alarm.
        if (signal?.aborted) break;
      }
    } finally {
      this.#settling.delete(key);
      const remaining = this.ctx.storage.kv.get<Note>(key);
      if (remaining !== undefined) await this.#wakeBy(noteDueAt(remaining));
    }
  }

  /**
   * Make the note's next due write to Google, if any, answering whether another may now be due
   * because the note was settled while it awaited.
   * - Unsettled, unposted and due: post NO_REPLY_YET, unless its gadget's hook is gone or its owner
   *   has left the conversation, when the question is dropped unsaid.
   * - Unsettled NOTE_TTL_MS after it was due: declined.
   * - Answered: delete the posted note. Declined: tell the asker NO_ANSWER. Uncertain: look for
   *   the post, to answer or decline.
   * The row is deleted once Google has taken what settles it; a failure is tried again a minute
   * on, for SETTLE_TTL_MS, after which it is dropped with nothing more said.
   */
  async #step(key: string, signal?: AbortSignal): Promise<boolean> {
    const kv = this.ctx.storage.kv;
    const note = kv.get<Note>(key);
    if (!note) return false;
    const now = Date.now();
    if (!chatAppConfigured(this.env)) {
      kv.delete(key);
      return false;
    }
    if (note.outcome === undefined && now >= note.dueAt + NOTE_TTL_MS) {
      kv.put<Note>(key, { ...note, outcome: "declined", settledAt: now, retryAt: now });
      return true;
    }
    if (noteDueAt(note) > now) return false;
    if (note.outcome !== undefined) {
      if (now >= (note.settledAt ?? note.dueAt + NOTE_TTL_MS) + SETTLE_TTL_MS ||
          (note.outcome === "answered" && note.posted === undefined)) {
        kv.delete(key);
        return false;
      }
      switch (note.outcome) {
        case "answered":
          // Nothing supersedes an answer.
          if (!await this.#unsay(note.posted!, signal)) return this.#failed(key, "answered");
          kv.delete(key);
          return false;
        case "declined": {
          const told = await this.#sayNoAnswer(key, note, signal);
          const current = kv.get<Note>(key);
          if (current?.outcome === "answered") {
            // Answered while the denial was being told: what it posted is to be deleted.
            const posted = current.posted ?? (told.ok ? told.posted : undefined);
            if (posted !== current.posted) kv.put<Note>(key, { ...current, posted });
            return true;
          }
          if (!told.ok) return this.#failed(key, "declined");
          kv.delete(key);
          return false;
        }
        case "uncertain":
          return this.#reconcile(key, note, signal);
      }
    }
    if (note.posted !== undefined) return false;
    // Its gadget's hook may have been turned off, or dropped, since the question was queued.
    const registration = this.#hooks.entries()
      .find(([, other]) => other.app?.connectionId === note.connectionId)?.[1];
    if (!registration) {
      kv.delete(key);
      return false;
    }
    // A DM with the app is checked only once the app has been removed from it, until found back.
    if (!note.dm || kv.get<boolean>(APP_CHECK_REQUIRED) === true) {
      const registrations = this.#appRegistrations(registration.authority);
      let joined: boolean;
      try {
        joined = await this.#ownerJoined(note.spaceName, registration.authority, false, signal);
      } catch (error) {
        logger.warn("failed to check a Chat bot hook's owner before a note", { event: "chat.app.note.owner.failed", error });
        return this.#failed(key, undefined);
      }
      // A DM's hooks stay, to answer once the app is added back.
      if (!joined && !note.dm) this.#dropRegistrations(registrations);
      const current = kv.get<Note>(key);
      if (!current) return false;
      if (current.outcome !== undefined) return true;
      if (!joined || !this.#hooks.entries().some(([, other]) => other.app?.connectionId === note.connectionId)) {
        kv.delete(key);
        return false;
      }
    }
    // The same for every attempt, so that one whose response was lost is not posted twice.
    const posted = await this.#say(note.spaceName, NO_REPLY_YET,
      { ...noteAudience(note), requestId: await requestIdFor(`noReplyYet:${key}`), signal });
    const current = kv.get<Note>(key);
    if (!current) {
      if (posted !== undefined) await this.#unsay(posted, signal);
      return false;
    }
    if (posted === undefined) return this.#failed(key, undefined);
    kv.put<Note>(key, { ...current, posted });
    // Settled while it was posting: delete it, or correct it, now.
    return current.outcome !== undefined;
  }

  /**
   * Settle an "uncertain" note by whether Google has the post its denied send may have made:
   * answered if it does, unless its question was sent after that post, declined if it has none,
   * and tried again later if it can't say.
   */
  async #reconcile(key: string, note: Note, signal?: AbortSignal): Promise<boolean> {
    let outcome: "answered" | "declined";
    let replyTime: number | undefined;
    try {
      const found = await this.#appApi(signal).getMessage(note.checkMessageName!);
      outcome = "answered";
      replyTime = found.createdAt.valueOf() || undefined;
    } catch (error) {
      if (!(error instanceof DeletedChatMessageError || (error instanceof ChatApiError && error.status === 404))) {
        logger.warn("failed to tell whether a denied Chat post was sent", { event: "chat.app.note.reconcile.failed", error });
        return this.#failed(key, "uncertain");
      }
      outcome = "declined";
    }
    const current = this.ctx.storage.kv.get<Note>(key);
    if (!current) return false;
    if (current.outcome === "uncertain") {
      if (outcome === "answered" && replyTime !== undefined && current.messageTime !== undefined &&
          current.messageTime > replyTime) {
        // Asked after the post: still waiting for its own answer.
        const { outcome: _outcome, checkMessageName: _check, settledAt: _settledAt, retryAt: _retryAt, ...unsettled } = current;
        this.ctx.storage.kv.put<Note>(key, unsettled);
      } else {
        this.ctx.storage.kv.put<Note>(key,
          { ...current, outcome, checkMessageName: undefined, settledAt: Date.now(), retryAt: Date.now() });
      }
    }
    return true;
  }

  /**
   * After a failed write for a note with `outcome`, try again a minute on; or, when it was settled
   * meanwhile, act on that at once (answering true).
   */
  async #failed(key: string, outcome: Note["outcome"]): Promise<boolean> {
    const current = this.ctx.storage.kv.get<Note>(key);
    if (!current) return false;
    if (current.outcome !== outcome) return true;
    const retryAt = Date.now() + MINUTE_MS;
    this.ctx.storage.kv.put<Note>(key, { ...current, retryAt });
    await this.#wakeBy(retryAt);
    return false;
  }

  /**
   * Tell a question's asker that no answer is coming, in place of its note when one was posted,
   * answering with the message that says so.
   */
  async #sayNoAnswer(key: string, note: Note, signal?: AbortSignal): Promise<{ ok: true; posted?: string } | { ok: false }> {
    if (note.posted === undefined) {
      const posted = await this.#say(note.spaceName, NO_ANSWER,
        { ...noteAudience(note), requestId: await requestIdFor(`noAnswer:${key}`), signal });
      return posted === undefined ? { ok: false } : { ok: true, posted };
    }
    try {
      await this.#appApi(signal).updateRawMessageText(note.posted, NO_ANSWER);
      return { ok: true, posted: note.posted };
    } catch (error) {
      // Deleted in Google Chat meanwhile, which leaves nothing to correct.
      if (error instanceof ChatApiError && error.status === 404) return { ok: true };
      logger.warn("failed to tell an asker that no answer is coming", { event: "chat.app.note.close.failed", error });
      return { ok: false };
    }
  }

  /** Delete a note the Chat app posted, answering whether Google no longer has it. */
  async #unsay(messageName: string, signal?: AbortSignal): Promise<boolean> {
    try {
      await this.#appApi(signal).deleteMessage(messageName);
      return true;
    } catch (error) {
      if (error instanceof ChatApiError && error.status === 404) return true;
      logger.warn("failed to delete a note the Chat app posted", { event: "chat.app.note.delete.failed", error });
      return false;
    }
  }

  /**
   * The driver's one alarm, which #wakeBy() and #reschedule() set for the earliest time any of
   * these is due:
   * - delivering each queued message whose (re)try time has come, with backoff on failure;
   * - forgetting finished messages once the 24-hour dedupe window has passed;
   * - renewing each subscription some hook still uses, retrying soon if renewal fails;
   * - dropping expired subscriptions no hook uses any more;
   * - forgetting which messages to the Chat app were routed once SEEN_TTL_MS has passed;
   * - telling an asker whose question waits that there is no reply yet, and closing it a day later
   *   (see #sweep()), after delivering, so that notes never hold back what gadgets are told.
   */
  async alarm(): Promise<void> {
    await this.#trackAccounts();
    const now = Date.now();
    await this.#hooks.run(now);
    await this.#sweep(Date.now());
    // Read in full before deleting; a run that hits the limit leaves the rest due at once.
    const expired = [...this.ctx.storage.kv.list<true>({
      prefix: SEEN_AT, end: seenAtKey(now - SEEN_TTL_MS + 1, ""), limit: MAX_SEEN_FORGOTTEN_PER_RUN,
    })];
    for (const [entry] of expired) {
      const key = seenKey(entry.slice(SEEN_AT.length + TIME_DIGITS + 1));
      // A resend routed again after its row expired filed a new row, under a later time.
      if (this.ctx.storage.kv.get<number>(key) === seenAtTime(entry)) this.ctx.storage.kv.delete(key);
      this.ctx.storage.kv.delete(entry);
    }
    // Listed up front: a request handled while a renewal awaits may list too, which would
    // invalidate a live iterator. Each is read again in its turn, as an enable handled meanwhile
    // may have subscribed again, or come to use it.
    const keys = [...this.ctx.storage.kv.list<Subscription>({ prefix: "sub:" })].map(([key]) => key);
    for (const key of keys) {
      const subscription = this.ctx.storage.kv.get<Subscription>(key);
      if (!subscription) continue;
      const authority = key.slice("sub:".length);
      // A Chat bot hook uses no subscription.
      const registration = this.#hooks.entries()
        .find(([, candidate]) => !candidate.app && candidate.authority === authority)?.[1];
      if (!registration) {
        // Unused subscriptions simply lapse.
        if (subscription.expireTime <= now) this.ctx.storage.kv.delete(key);
      } else if (subscription.renewAt <= now) {
        await this.#renew(registration, subscription).catch(error => {
          logger.warn("failed to renew a Chat subscription", { event: "chat.hooks.renew.failed", error });
          // An enable may have replaced the subscription meanwhile, which this must not overwrite.
          if (this.ctx.storage.kv.get<Subscription>(key)?.name !== subscription.name) return;
          this.ctx.storage.kv.put(key, { ...subscription, renewAt: now + RENEW_RETRY_MS });
        });
      }
    }
    await this.#reschedule();
  }

  /**
   * Tell the account that this driver holds hooks of its, so that disconnecting it reaches them.
   * Refuses an account disconnected already, or meanwhile: its hooks were dropped then.
   */
  async #track(userObjectId: string, spaceName: string): Promise<void> {
    const tracked = await this.#account(userObjectId).trackHookDriver({ kind: "chat", name: spaceName });
    if (!tracked || this.ctx.storage.kv.get(forgottenKey(userObjectId)) !== undefined) throw new Error(DISCONNECTED);
    this.ctx.storage.kv.put(trackedKey(userObjectId), Date.now());
  }

  /**
   * Tell each account with hooks here that this driver holds them, as register() does, and again
   * each TRACKING_RECHECK_MS. A hook registered before accounts kept track has no record of it,
   * which disconnecting its account needs to reach it; failing, it is told at the next alarm. An
   * account disconnected without dropping its hooks here, before it could be told or by a
   * disconnect that couldn't reach this driver, has them dropped now.
   */
  async #trackAccounts(): Promise<void> {
    const kv = this.ctx.storage.kv;
    const due = new Map(this.#hooks.entries()
      .filter(([, { userObjectId }]) => (kv.get<number>(trackedKey(userObjectId)) ?? 0) <= Date.now() - TRACKING_RECHECK_MS)
      .map(([, { userObjectId, spaceName }]) => [userObjectId, spaceName]));
    for (const [userObjectId, spaceName] of due) {
      try {
        if (await this.#account(userObjectId).trackHookDriver({ kind: "chat", name: spaceName })) {
          kv.put(trackedKey(userObjectId), Date.now());
        } else {
          await this.forgetAccount(userObjectId);
        }
      } catch (error) {
        logger.warn("failed to note a Chat hook driver with its account", { event: "chat.hooks.track.failed", error });
      }
    }
  }

  /**
   * Create the account's subscription to this space, joining any creation already in flight.
   * Refuses, and deletes, a subscription Google attributes to anyone else.
   */
  #subscribe({ spaceName, authority, userObjectId }: Registration): Promise<void> {
    return this.#subscribing.run(authority, async () => {
      const api = new WorkspaceEventsApi(this.#tokens(userObjectId));
      const created = await api.create(spaceName, this.env.PUBSUB_CHAT_TOPIC!);
      if (created.authority !== authority) {
        await api.delete(created.name);
        throw new Error("This Google Chat connection now belongs to a different Google account. Reconnect the original account.");
      }
      this.#putSubscription(authority, created);
    });
  }

  async #renew(registration: Registration, subscription: Subscription): Promise<void> {
    const api = new WorkspaceEventsApi(this.#tokens(registration.userObjectId));
    const current = await api.get(subscription.name);
    if (!current || current.state === "DELETED" || Date.parse(current.expireTime) <= Date.now()) {
      return this.#subscribe(registration);
    }
    this.#putSubscription(registration.authority, await api.renew(current));
  }

  #putSubscription(authority: string, subscription: SubscriptionRaw): void {
    this.ctx.storage.kv.put<Subscription>(subscriptionKey(authority), {
      name: subscription.name,
      expireTime: Date.parse(subscription.expireTime),
      renewAt: Date.now() + RENEW_INTERVAL_MS,
    });
  }

  #tokens(userObjectId: string): AccessTokenProvider {
    const account = this.#account(userObjectId);
    return async opts => (await account.getAccessToken(opts)).token;
  }

  #account(userObjectId: string) {
    return this.ctx.exports.UserAccount.get(this.ctx.exports.UserAccount.idFromString(userObjectId));
  }

  async #wakeBy(time: number): Promise<void> {
    const current = await this.ctx.storage.getAlarm();
    if (current === null || time < current) await this.ctx.storage.setAlarm(time);
  }

  async #reschedule(): Promise<void> {
    let next = Infinity;
    const wakeAt = (time: number) => {
      next = Math.min(next, time);
    };
    const queueDue = this.#hooks.nextDue();
    if (queueDue !== undefined) wakeAt(queueDue);
    const authorities = new Set(this.#hooks.entries()
      .filter(([, registration]) => !registration.app).map(([, registration]) => registration.authority));
    for (const [key, subscription] of this.ctx.storage.kv.list<Subscription>({ prefix: "sub:" })) {
      wakeAt(authorities.has(key.slice("sub:".length)) ? subscription.renewAt : subscription.expireTime);
    }
    for (const [entry] of this.ctx.storage.kv.list<true>({ prefix: SEEN_AT, limit: 1 })) {
      wakeAt(seenAtTime(entry) + SEEN_TTL_MS);
    }
    const now = Date.now();
    for (const [key, note] of this.ctx.storage.kv.list<Note>({ prefix: NOTE })) {
      // One being written wakes the alarm itself when done (see #settle()); until then, a bounded
      // wake recovers it should this object be reset mid-write, without waking at once.
      wakeAt(this.#settling.has(key) ? Math.max(noteDueAt(note), now + INLINE_SETTLE_BUDGET_MS) : noteDueAt(note));
    }
    for (const [entry] of this.ctx.storage.kv.list<true>({ prefix: ROUTE_AT, limit: 1 })) {
      wakeAt(routeAtTime(entry) + ROUTE_TTL_MS);
    }
    if (next !== Infinity) await this.ctx.storage.setAlarm(next);
  }

  /** The app's client, `signal` aborting its requests and the token exchanges they start. */
  #appApi(signal?: AbortSignal): ChatApi {
    return new ChatApi(chatAppTokens(this.env, signal), signal);
  }

  /**
   * Post as the Chat app, to `viewer` alone when set, and answer with the message's name. Never
   * throws, since a failed event is sent again, which would repeat whatever was said; `requestId`
   * makes Google answer a repeat with the message the first attempt posted. `signal` aborts it.
   */
  async #say(spaceName: string, text: string,
             to: { threadName?: string; viewer?: string; requestId?: string; signal?: AbortSignal } = {},
  ): Promise<string | undefined> {
    try {
      const posted = await this.#appApi(to.signal).createRawMessage(spaceName,
        { text, threadName: to.threadName, privateMessageViewer: to.viewer }, { requestId: to.requestId });
      return posted.name;
    } catch (error) {
      logger.warn("failed to post as the Chat app", { event: "chat.app.say.failed", error });
      return undefined;
    }
  }
}

/** A UUID-shaped `messages.create` request ID, the same for every send of what `seed` names. */
async function requestIdFor(seed: string): Promise<string> {
  const hex = [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(seed)))]
    .slice(0, 16).map(byte => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/** Where a question's notes are shown: in its thread, to its asker alone outside a DM. */
const noteAudience = (note: Note) => ({ threadName: note.threadName, viewer: note.dm ? undefined : note.asker });

// ── Workspace Events API ────────────────────────────────────────────

const EVENTS_API_BASE = "https://workspaceevents.googleapis.com/v1";
const MESSAGE_CREATED = "google.workspace.chat.message.v1.created";
const MESSAGES_CREATED = "google.workspace.chat.message.v1.batchCreated";

type SubscriptionRaw = {
  name: string; authority: string; state: string; expireTime: string;
  notificationEndpoint?: { pubsubTopic?: string };
};
type OperationRaw = { name: string; done?: boolean; response?: SubscriptionRaw; error?: { code?: number } };

class WorkspaceEventsApi {
  constructor(private getAccessToken: AccessTokenProvider) {}

  /** Create the account's subscription, or adopt the one an unanswered earlier create left. */
  async create(spaceName: string, topic: string): Promise<SubscriptionRaw> {
    const targetResource = `//chat.googleapis.com/${spaceName}`;
    try {
      return await this.#operation("subscriptions.create", "/subscriptions", "POST", {
        targetResource,
        eventTypes: [MESSAGE_CREATED],
        notificationEndpoint: { pubsubTopic: topic },
        payloadOptions: { includeResource: true },
      });
    } catch (error) {
      // Google holds one subscription per app, account and space, so a create that outlived our
      // wait, or whose response was lost, refuses the next. It is ours if it publishes to our
      // topic, and is renewed, since it may be in its last minutes.
      if (!(error instanceof ChatApiError && error.rpcCode === "ALREADY_EXISTS")) throw error;
      const filter = `event_types:"${MESSAGE_CREATED}" AND target_resource="${targetResource}"`;
      const { subscriptions = [] } = await this.#request<{ subscriptions?: SubscriptionRaw[] }>(
        "subscriptions.list", `/subscriptions?filter=${encodeURIComponent(filter)}`);
      const existing = subscriptions.find(candidate => candidate.notificationEndpoint?.pubsubTopic === topic);
      if (!existing) throw error;
      return this.renew(existing);
    }
  }

  /** The subscription, or null once Google no longer has it. */
  async get(name: string): Promise<SubscriptionRaw | null> {
    try {
      return await this.#request<SubscriptionRaw>("subscriptions.get", `/${name}`);
    } catch (error) {
      if (error instanceof ChatApiError && error.status === 404) return null;
      throw error;
    }
  }

  /** Extend the subscription to its maximum lifetime, reactivating it first if Google suspended it. */
  async renew({ name, state }: SubscriptionRaw): Promise<SubscriptionRaw> {
    if (state === "SUSPENDED") await this.#operation("subscriptions.reactivate", `/${name}:reactivate`, "POST", {});
    return this.#operation("subscriptions.patch", `/${name}?updateMask=ttl`, "PATCH", { ttl: "0s" });
  }

  /** Delete the subscription; Google finishes the operation without us. */
  async delete(name: string): Promise<void> {
    await this.#request("subscriptions.delete", `/${name}`, { method: "DELETE" });
  }

  /** Subscription writes are long-running operations; wait briefly for one to finish. */
  async #operation(operation: string, path: string, method: string, body: object): Promise<SubscriptionRaw> {
    let result = await this.#request<OperationRaw>(operation, path, { method, body: JSON.stringify(body) });
    for (let attempt = 0; !result.done; attempt++) {
      if (attempt === 5) throw new Error(`Google Workspace Events ${operation} did not finish in time.`);
      await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
      result = await this.#request<OperationRaw>(operation, `/${result.name}`);
    }
    if (!result.response) {
      throw new Error(`Google Workspace Events ${operation} failed [code=${result.error?.code ?? "unknown"}]`);
    }
    return result.response;
  }

  async #request<T>(operation: string, path: string, init: RequestInit = {}): Promise<T> {
    const response = await fetchWithAuthRetry(`${EVENTS_API_BASE}${path}`, {
      ...init, headers: { "Content-Type": "application/json" },
    }, this.getAccessToken);
    if (!response.ok) await chatApiFailure(operation, response);
    return response.json<T>();
  }
}

// ── Push ingest ─────────────────────────────────────────────────────

/** Queue the new messages one Workspace Events push reports with their space's driver; ignore anything else. */
export async function ingestChatPush(attributes: Record<string, string>, data: string,
                                     exports: Cloudflare.Exports): Promise<void> {
  const type = attributes["ce-type"];
  const spaceName = attributes["ce-subject"]?.match(/^\/\/chat\.googleapis\.com\/(spaces\/[^/]+)$/)?.[1];
  const subscription = attributes["ce-source"]?.match(/^\/\/workspaceevents\.googleapis\.com\/(subscriptions\/[^/]+)$/)?.[1];
  if ((type !== MESSAGE_CREATED && type !== MESSAGES_CREATED) || !spaceName || !subscription) return;
  const event = JSON.parse(data) as {
    message?: ChatMessageRaw;
    messages?: { message?: ChatMessageRaw }[];
  };
  const messages = type === MESSAGE_CREATED ? [event.message] : (event.messages ?? []).map(entry => entry.message);
  await exports.ChatHookDriver.getByName(spaceName)
    .ingest(subscription, messages.filter(message => message !== undefined));
}
