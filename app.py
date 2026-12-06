"""Single-process seller worker. Never run multiple copies against this account."""
import json
import logging
import os
import re
import traceback
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlencode, urlsplit, urlunsplit, parse_qsl

import requests
from flask import Flask, jsonify
from waitress import serve
from FunPayAPI import Account, Runner, enums, exceptions, types
from bs4 import BeautifulSoup
from FunPayAPI.updater.events import NewMessageEvent, MessageEventsStack

log = logging.getLogger("nimi")
app = Flask(__name__)
state = {"last_success": 0.0, "greeting_failed": False}
GREETING_TEXT = (
    "Привет! Здесь можно купить NimiClean.\n\n"
    "После оплаты бот отправит ключ и ссылку на скачивание в чат заказа.\n\n"
    "Если есть вопрос — напиши его здесь, продавец ответит, когда будет на связи."
)


@dataclass
class Config:
    golden: str
    sb_url: str
    sb_key: str
    download: str
    title: str
    category: int
    dry: bool
    skipped: set
    interval: int

    @classmethod
    def load(cls):
        dry = os.getenv("DRY_RUN", "true").lower() != "false"
        cfg = cls(
            os.environ["FUNPAY_GOLDEN_KEY"].strip(),
            os.getenv("SUPABASE_URL", "").rstrip("/"),
            os.getenv("SUPABASE_SERVICE_KEY", ""),
            os.getenv("DOWNLOAD_URL", ""),
            os.getenv("FUNPAY_TITLE", "").strip(),
            int(os.getenv("FUNPAY_SUBCATEGORY_ID") or "0"), dry,
            {s.strip().lstrip("#") for s in os.getenv("SKIP_ORDER_IDS", "").split(",") if s.strip()},
            max(30, int(os.getenv("POLL_SECONDS", "60"))),
        )
        if not cfg.golden:
            raise ValueError("FUNPAY_GOLDEN_KEY missing")
        if not dry:
            if not all([cfg.title, cfg.category > 0, cfg.sb_key, cfg.sb_url, cfg.download]):
                raise ValueError("Live configuration incomplete")
            if urlsplit(cfg.sb_url).scheme != "https" or urlsplit(cfg.download).scheme != "https":
                raise ValueError("HTTPS URLs required")
            if cfg.sb_key.startswith(("sb_publishable_", "sb_anon_")):
                raise ValueError("A server secret/service_role key is required")
            if os.getenv("LIVE_STOCK_CONFIRMED") != "yes" or os.getenv("DOWNLOAD_VERIFIED") != "yes":
                raise ValueError("Confirm stock, old orders and download before live mode")
        return cfg


def log_safe_failure(label, exc, phase):
    response = getattr(exc, "response", None)
    request = getattr(response, "request", None)
    path = urlsplit(getattr(request, "url", "") or "").path
    if path in ("", "/"):
        endpoint = "home_or_unknown"
    elif path.startswith("/orders/trade"):
        endpoint = "sales_list"
    elif path.startswith("/orders/"):
        endpoint = "order_details"
    elif path.startswith("/runner"):
        endpoint = "runner"
    elif path.startswith("/chat"):
        endpoint = "chat"
    else:
        endpoint = "other"
    # Frame metadata only: NO exception text, locals, source code or response.
    frames = traceback.extract_tb(exc.__traceback__)
    trace = " > ".join(f"{os.path.basename(f.filename)}:{f.lineno}:{f.name}" for f in frames[-8:])
    log.error("SAFE_TRACE label=%s phase=%s type=%s http=%s endpoint=%s frames=%s",
              label, phase, type(exc).__name__, getattr(response, "status_code", None), endpoint, trace)


class CookieSessionAccount(Account):
    """Keep ALL server-set cookies, including those set during redirects.

    Original Account.method uses independent requests and a hand-written
    Cookie header containing only golden_key and PHPSESSID.
    A separate instance/session is owned by each worker thread.
    """
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http_session = requests.Session()
        self.http_session.cookies.set("golden_key", self.golden_key,
                                      domain="funpay.com", path="/")
        self._logged_cookie_names = set()

    def _Account__parse_messages(self, json_messages, chat_id,
                                 interlocutor_id=None, interlocutor_username=None,
                                 from_id=0):
        # Override the exact private method used by the pinned FunPayAPI.
        # Author identity comes from the server JSON, never from message text.
        if not isinstance(json_messages, list):
            raise TypeError("Unexpected message list shape")
        messages = []
        names = {self.id: self.username, 0: "FunPay"}
        if interlocutor_id is not None:
            names[interlocutor_id] = interlocutor_username
        for raw in json_messages:
            if not isinstance(raw, dict):
                raise TypeError("Unexpected message shape")
            try:
                message_id = int(raw["id"])
                author_id = int(raw["author"])
            except (KeyError, TypeError, ValueError):
                raise ValueError("Invalid server message identity") from None
            if message_id < from_id:
                continue
            html = raw.get("html") or ""
            if not isinstance(html, str):
                raise TypeError("Unexpected message HTML type")
            doc = BeautifulSoup(html, "html.parser")
            author_node = doc.select_one(".media-user-name")
            badge = None
            if author_node is not None:
                name_node = author_node.find("a")
                if name_node is not None:
                    names[author_id] = name_node.get_text(strip=True)
                badge_node = author_node.select_one(".badge, .label, .chat-author-badge")
                if badge_node is not None:
                    badge = badge_node.get_text(strip=True) or None
            image_node = doc.select_one("a.chat-img-link")
            image_link = image_node.get("href") if image_node is not None else None
            if author_id == 0:
                body = doc.select_one(".alert, .message-text, .chat-message-text")
            else:
                # Do not require a DIV: text may be inside a SPAN/other element.
                body = doc.select_one(".message-text, .chat-message-text, [data-role='message-text']")
            text = body.get_text() if body is not None else ""
            if body is None:
                # Some server messages contain only an HTML fragment, without
                # the old .message-text wrapper. Content is never logged.
                for node in doc.select("script, style"):
                    node.decompose()
                text = doc.get_text(" ", strip=True)
            by_bot = False
            marker = self.bot_character
            if text and marker and text.startswith(marker):
                text = text[len(marker):]
                by_bot = True
            # Always use a string, even for images: the old Runner slices .text.
            message = types.Message(message_id, text, chat_id, interlocutor_username,
                                    names.get(author_id), author_id, html, image_link,
                                    determine_msg_type=False)
            message.by_bot = by_bot
            message.badge = badge
            message.type = enums.MessageTypes.NON_SYSTEM if author_id != 0 else message.get_message_type()
            messages.append(message)
        return messages

    def get_chats_histories(self, chats_data):
        try:
            return super().get_chats_histories(chats_data)
        except Exception as exc:
            # Runner suppresses the underlying exception; surface safe metadata
            # before it retries. Do not emit raw third-party exception strings.
            log_safe_failure("chat_history", exc, "parse_or_fetch_history")
            raise RuntimeError("Chat history failed; see SAFE_TRACE") from None

    def method(self, request_method, api_method, headers, payload,
               exclude_phpsessid=False, raise_not_200=False):
        link = api_method if api_method.startswith("https://funpay.com") else "https://funpay.com/" + api_method
        parsed = urlsplit(link)
        if parsed.scheme != "https" or parsed.hostname != "funpay.com":
            raise ValueError("Unexpected FunPay endpoint")
        request_headers = {k: v for k, v in headers.items() if k.lower() != "cookie"}
        if self.user_agent:
            request_headers["user-agent"] = self.user_agent
        if exclude_phpsessid:
            for cookie in list(self.http_session.cookies):
                if cookie.name == "PHPSESSID":
                    self.http_session.cookies.clear(cookie.domain, cookie.path, cookie.name)
        response = self.http_session.request(
            request_method, link, headers=request_headers, data=payload,
            timeout=self.requests_timeout, proxies=self.proxy or {})
        # requests.Session handles Set-Cookie from redirects and final response.
        # Keep the parent Account's exposed PHP session value in sync.
        for cookie in self.http_session.cookies:
            if cookie.name == "PHPSESSID" and cookie.domain.lstrip(".") == "funpay.com":
                self.phpsessid = cookie.value
        names = {c.name for c in self.http_session.cookies}
        if names != self._logged_cookie_names:
            # Names only, never values; useful to confirm cookie persistence.
            log.info("FUNPAY_COOKIE_STATE count=%s php_session=%s additional_cookies=%s",
                     len(names), "PHPSESSID" in names,
                     len(names - {"golden_key", "PHPSESSID"}))
            self._logged_cookie_names = names
        if response.status_code == 403:
            raise exceptions.UnauthorizedError(response)
        if response.status_code != 200 and raise_not_200:
            raise exceptions.RequestFailedError(response)
        return response


class Store:
    def __init__(self, cfg):
        self.base = cfg.sb_url + "/rest/v1"
        self.session = requests.Session()
        self.session.headers.update({"apikey": cfg.sb_key, "Content-Type": "application/json"})
        # Legacy JWT service_role keys require Authorization; new sb_secret keys
        # are sent only through apikey, not as a bearer JWT.
        if cfg.sb_key.startswith("eyJ"):
            self.session.headers["Authorization"] = "Bearer " + cfg.sb_key

    def request(self, method, path, **kwargs):
        r = self.session.request(method, self.base + path, timeout=25, **kwargs)
        if not r.ok:
            # Log only HTTP status and a validated PostgreSQL/PostgREST code.
            # No response message/body, URL, API key or request payload.
            db_code = "unknown"
            try:
                obj = r.json()
                candidate = obj.get("code") if isinstance(obj, dict) else None
                if isinstance(candidate, str) and re.fullmatch(r"[A-Z0-9_]{1,32}", candidate):
                    db_code = candidate
            except (ValueError, TypeError):
                pass
            operation = {
                "/rpc/nimi_claim_funpay_greeting": "claim_greeting",
                "/nimi_funpay_greetings": "greeting_status",
                "/rpc/nimi_reserve_funpay_keys": "reserve_keys",
                "/nimi_funpay_deliveries": "order_status",
                "/nimi_funpay_delivery_items": "item_status",
            }.get(path, "other")
            log.error("DATABASE_ERROR http=%s code=%s operation=%s",
                      r.status_code, db_code, operation)
            raise RuntimeError("Database HTTP " + str(r.status_code))
        return r.json() if r.content else None

    def claim_greeting(self, chat_id, message_id):
        result = self.request("POST", "/rpc/nimi_claim_funpay_greeting", json={
            "p_chat_id": str(chat_id), "p_message_id": message_id})
        if type(result) is not bool:
            raise RuntimeError("Unexpected greeting claim response")
        return result

    def mark_greeting_sent(self, chat_id):
        self.request("PATCH", "/nimi_funpay_greetings", params={"chat_id": "eq." + str(chat_id)},
                     json={"sent_at": datetime.now(timezone.utc).isoformat()})

    def delivered(self, order_id):
        data = self.request("GET", "/nimi_funpay_deliveries", params={
            "order_id": "eq." + order_id, "select": "delivered_at"})
        return bool(data and data[0]["delivered_at"])

    def reserve(self, order_id, quantity):
        data = self.request("POST", "/rpc/nimi_reserve_funpay_keys", json={
            "p_order_id": order_id, "p_quantity": quantity})
        if not isinstance(data, list) or len(data) != quantity:
            raise RuntimeError("Unexpected RPC response")
        data.sort(key=lambda row: row["item_position"])
        if [row["item_position"] for row in data] != list(range(1, quantity + 1)):
            raise RuntimeError("Unexpected positions")
        return data

    def mark_item_delivered(self, order_id, position):
        self.request("PATCH", "/nimi_funpay_delivery_items", params={
            "order_id": "eq." + order_id, "position": "eq." + str(position)},
            json={"delivered_at": datetime.now(timezone.utc).isoformat()})

    def mark_delivered(self, order_id):
        self.request("PATCH", "/nimi_funpay_deliveries", params={"order_id": "eq." + order_id},
                     json={"delivered_at": datetime.now(timezone.utc).isoformat()})


def check_greeting_database(cfg):
    # Our SQL validates these invalid arguments before any INSERT. Expected
    # P0001/INVALID_GREETING_EVENT proves the RPC is reachable with this key.
    store = Store(cfg)
    try:
        r = store.session.post(store.base + "/rpc/nimi_claim_funpay_greeting",
                               json={"p_chat_id": "", "p_message_id": 0}, timeout=25)
        try:
            obj = r.json()
        except ValueError:
            obj = {}
        if (isinstance(obj, dict) and obj.get("code") == "P0001"
                and obj.get("message") == "INVALID_GREETING_EVENT"):
            log.info("DATABASE_CHECK_OK greeting_rpc_accessible; no greeting reserved")
            return
        candidate = obj.get("code") if isinstance(obj, dict) else None
        code = candidate if isinstance(candidate, str) and re.fullmatch(r"[A-Z0-9_]{1,32}", candidate) else "unknown"
        log.error("DATABASE_CHECK_FAILED http=%s code=%s", r.status_code, code)
    except Exception as exc:
        log.error("DATABASE_CHECK_FAILED type=%s", type(exc).__name__)


def download_link(base, key):
    # Public download page: NEVER send the buyer's license key to file hosting.
    # Licensing remains in Supabase and the application activation flow.
    return base


def process(acc, store, cfg, short):
    if short.id in cfg.skipped or short.status != enums.OrderStatuses.PAID:
        return
    if not cfg.dry and store.delivered(short.id):
        return
    order = acc.get_order(short.id)
    if order.status != enums.OrderStatuses.PAID or order.seller_id != acc.id:
        return
    if order.buyer_id != short.buyer_id:
        raise RuntimeError("Buyer identity mismatch")
    title = (order.short_description or "").strip()
    category = getattr(order.subcategory, "id", None)
    if cfg.dry:
        log.info("PREVIEW order=%s title=%s subcategory=%s quantity=%s",
                 short.id, json.dumps(title, ensure_ascii=False), category, short.amount)
        return
    if title != cfg.title or category != cfg.category:
        return
    quantity = short.amount
    if type(quantity) is not int or not 1 <= quantity <= 56:
        raise RuntimeError("Quantity outside supported range 1..56")
    chat = acc.get_chat_by_name(order.buyer_username, True)
    if chat is None or chat.name != order.buyer_username:
        raise RuntimeError("Buyer chat unavailable")
    allocations = store.reserve(short.id, quantity)
    for item in allocations:
        if item["already_delivered"]:
            continue
        # Recheck refund/closure before each outbound message. There is still
        # an unavoidable race between this check and the send on FunPay.
        current = acc.get_order(short.id)
        if (current.status != enums.OrderStatuses.PAID
                or current.seller_id != acc.id or current.buyer_id != order.buyer_id):
            raise RuntimeError("Order changed during delivery; manual review required")
        position = item["item_position"]
        key = item["license_key"]
        text = (f"Спасибо за покупку NimiClean! Заказ #{short.id}\n"
                f"Ключ {position} из {quantity}: {key}\n\n"
                f"Скачать NimiClean:\n{download_link(cfg.download, key)}\n\n"
                "Запустите программу и введите ключ. Лицензия навсегда для одного ПК. "
                "Ключ привязывается при первой активации.\n"
                "Если возникнут проблемы, напишите в этот чат.")
        acc.send_message(chat.id, text)
        store.mark_item_delivered(short.id, position)
        log.info("ITEM_DELIVERED order=%s position=%s total=%s", short.id, position, quantity)
        # Pace large orders; avoid a burst of dozens of messages.
        time.sleep(3)
    store.mark_delivered(short.id)
    log.info("DELIVERED order=%s quantity=%s", short.id, quantity)


def scan(acc, store, cfg):
    cursor = None
    seen = set()
    had_error = False
    for _ in range(100):
        cursor_next, orders = acc.get_sells(start_from=cursor, include_paid=True,
                                           include_closed=False, include_refunded=False,
                                           state="paid")
        for short in orders:
            try:
                process(acc, store, cfg, short)
            except Exception as exc:
                # Type only: third-party exceptions may contain cookies/keys.
                log_safe_failure("order", exc, "process_order")
                log.error("ORDER_ERROR order=%s type=%s; inspect stock/config/network",
                          short.id, type(exc).__name__)
                had_error = True
        if not cursor_next:
            if had_error:
                raise RuntimeError("One or more orders need attention")
            return
        if cursor_next in seen:
            raise RuntimeError("Pagination repeated")
        seen.add(cursor_next)
        cursor = cursor_next
    raise RuntimeError("Pagination limit: manual review needed")


def worker(cfg):
    store = Store(cfg) if not cfg.dry else None
    acc = None
    while True:
        phase = "login" if acc is None else "scan"
        try:
            if acc is None:
                acc = CookieSessionAccount(cfg.golden, requests_timeout=25).get()
                log.info("Connected to FunPay; version=MULTI-3-DB-DIAG mode=%s", "DRY_RUN" if cfg.dry else "LIVE")
            phase = "scan"
            scan(acc, store, cfg)
            state["last_success"] = time.monotonic()
        except Exception as exc:
            log_safe_failure("sales", exc, phase)
            log.error("WORKER_ERROR type=%s; retry on next poll", type(exc).__name__)
            acc = None
        time.sleep(cfg.interval)


def handle_greeting(acc, store, cfg, message):
    # System notices have author_id=0. Never trigger on our own messages,
    # support badges, missing/invalid IDs or messages in the public chat.
    author_id = getattr(message, "author_id", None)
    if (type(author_id) is not int or author_id <= 0 or author_id == acc.id
            or getattr(message, "by_bot", False) or getattr(message, "badge", None)
            or not str(getattr(message, "chat_id", "")).isdigit()
            or int(message.chat_id) <= 0
            or type(getattr(message, "id", None)) is not int or message.id <= 0):
        return
    if cfg.dry:
        log.info("GREETING_PREVIEW chat=%s; nothing sent", message.chat_id)
        return
    # Claim BEFORE sending: a restart or repeated event cannot spam the chat.
    # A send failure/ambiguous outcome is deliberately NOT retried automatically.
    if not store.claim_greeting(message.chat_id, message.id):
        return
    try:
        acc.send_message(message.chat_id, GREETING_TEXT)
        store.mark_greeting_sent(message.chat_id)
        log.info("GREETING_SENT chat=%s", message.chat_id)
    except Exception as exc:
        state["greeting_failed"] = True
        log.error("GREETING_UNCERTAIN chat=%s type=%s; manual review, no automatic resend",
                  message.chat_id, type(exc).__name__)




def safe_server_error(response, acc, cfg):
    # Only standard error fields, not payloads, headers, account data or HTML.
    try:
        obj = response.json()
    except Exception:
        return "unavailable"
    secrets = [cfg.golden, cfg.sb_key, getattr(acc, "csrf_token", ""),
               getattr(acc, "phpsessid", "")]
    def clean(value):
        if isinstance(value, bool) or isinstance(value, int):
            return value
        if not isinstance(value, str):
            return "[structured value omitted]"
        for secret in secrets:
            if secret:
                value = value.replace(str(secret), "[REDACTED]")
        if "<" in value or ">" in value:
            return "[markup omitted]"
        value = re.sub(r"https?://\S+", "[URL]", value)
        value = re.sub(r"[\w.+-]+@[\w.-]+", "[EMAIL]", value)
        value = re.sub(r"NIMI-[A-Za-z0-9-]+", "[LICENSE]", value, flags=re.I)
        value = re.sub(r"[A-Za-z0-9_./+=-]{16,}", "[TOKEN]", value)
        value = re.sub(r"\d{5,}", "[NUMBER]", value)
        return value[:240]
    if not isinstance(obj, dict):
        return "non-object-json"
    fields = {}
    for key in ("error", "errors", "msg", "message", "code", "error_description", "detail"):
        if key in obj:
            value = obj[key]
            if isinstance(value, dict):
                fields[key] = {k: clean(value[k]) for k in ("code", "message", "msg", "error") if k in value}
            else:
                fields[key] = clean(value)
    return json.dumps(fields, ensure_ascii=False) if fields else "no-standard-error-fields"


class LastMessageGreetingRunner(Runner):
    """Greeting-only runner: never replay whole chat history as new events."""
    def generate_new_message_events(self, chats_data):
        # Parent parse_chat_updates calls this only for CHANGED chats after
        # the initial snapshot, not for all chats at startup.
        histories = self.account.get_chats_histories(chats_data)
        result = {}
        for chat_id in chats_data:
            messages = histories.get(chat_id) or histories.get(str(chat_id)) or []
            if not messages:
                continue
            latest = max(messages, key=lambda m: m.id)
            if latest.id <= self.last_messages_ids.get(chat_id, 0):
                continue
            self.last_messages_ids[chat_id] = latest.id
            self.init_messages.pop(chat_id, None)
            stack = MessageEventsStack()
            event = NewMessageEvent("greeting-latest", latest, stack)
            stack.add_events([event])
            result[chat_id] = [event]
        return result


def greeting_worker(cfg):
    store = Store(cfg) if not cfg.dry else None
    acc = None
    while True:
        try:
            # Dedicated account/session: never share the sales worker's
            # mutable requests session/Runner state across threads.
            acc = CookieSessionAccount(cfg.golden, requests_timeout=25).get()
            runner = LastMessageGreetingRunner(acc, disabled_order_requests=True)
            log.info("Greeting listener started; mode=%s", "DRY_RUN" if cfg.dry else "LIVE")
            for event in runner.listen(requests_delay=10, ignore_exceptions=False):
                if event.type == enums.EventTypes.NEW_MESSAGE:
                    handle_greeting(acc, store, cfg, event.message)
        except Exception as exc:
            state["greeting_failed"] = True
            log_safe_failure("greeting", exc, "listen")
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            request = getattr(response, "request", None)
            method = getattr(request, "method", None)
            path = urlsplit(getattr(request, "url", "") or "").path
            # Do not expose URLs, query strings, cookies, payloads or HTML.
            endpoint = "runner" if path == "/runner/" else "chat" if path.startswith("/chat/") else "other"
            # Only fixed diagnostic labels are emitted. Never print raw response
            # bodies, request payloads, headers, cookies or exception strings.
            body = (getattr(response, "text", "") or "")[:32768].lower()
            labels = []
            for label, needles in {
                "csrf": ("csrf", "cross-site", "cross site"),
                "session": ("session", "сесси"),
                "auth": ("unauthor", "not logged", "авториза"),
                "request_format": ("invalid request", "bad request", "malformed", "некорректн"),
                "token": ("token", "токен"),
                "rate_limit": ("too many", "rate limit", "слишком част"),
                "challenge": ("captcha", "challenge-platform", "just a moment"),
            }.items():
                if any(needle in body for needle in needles):
                    labels.append(label)
            kind = "json" if body.lstrip().startswith(("{", "[")) else "html" if "<html" in body or "<!doctype" in body else "text"
            log.error("FUNPAY_SERVER_ERROR http=%s details=%s", status, safe_server_error(response, acc, cfg))
            log.error("GREETING_WORKER_ERROR type=%s http=%s method=%s endpoint=%s body_kind=%s hints=%s csrf_present=%s session_present=%s; retry in 60 seconds",
                      type(exc).__name__, status, method, endpoint, kind,
                      ",".join(labels) or "unclassified", bool(getattr(acc, "csrf_token", None)),
                      bool(getattr(acc, "phpsessid", None)))
            time.sleep(60)


@app.get("/")
@app.get("/health")
def health():
    recent = bool(state["last_success"] and time.monotonic() - state["last_success"] < 600)
    return jsonify(status="ok" if recent else "starting_or_degraded",
                   greeting_attention=state["greeting_failed"]), 200 if recent else 503


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config.load()
    if cfg.dry and cfg.sb_url and cfg.sb_key:
        threading.Thread(target=check_greeting_database, args=(cfg,), daemon=True).start()
    threading.Thread(target=worker, args=(cfg,), daemon=True).start()
    if os.getenv("GREETING_ENABLED", "false").lower() == "true":
        threading.Thread(target=greeting_worker, args=(cfg,), daemon=True).start()
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threads=4)
