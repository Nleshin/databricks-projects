"""Business data generation, state persistence, and batch publication."""

from __future__ import annotations

import csv
import errno
import json
import logging
import os
import random
import tempfile
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

LOG = logging.getLogger(__name__)
UTC = timezone.utc
ENTITY_IDS = {
    "customers": "customer_id", "products": "product_id", "carts": "cart_id",
    "cart_items": "cart_item_id", "orders": "order_id", "order_items": "order_item_id",
    "payments": "payment_id", "shipments": "shipment_id", "customer_activity": "event_id",
    "reviews": "review_id",
}
PREFIXES = {"customers": "CUST", "products": "PROD", "carts": "CART", "cart_items": "CITEM",
            "orders": "ORD", "order_items": "OITEM", "payments": "PAY", "shipments": "SHIP",
            "customer_activity": "EVT", "reviews": "REV"}


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def money(value: float | Decimal) -> str:
    return str(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _to_json_state(value: Any) -> Any:
    if isinstance(value, tuple):
        return [_to_json_state(item) for item in value]
    return value


def _from_json_state(value: Any) -> Any:
    if isinstance(value, list):
        return tuple(_from_json_state(item) for item in value)
    return value


class RetailGenerator:
    """Run a recoverable batch and persist a continuous retail simulation."""

    def __init__(self, config: dict[str, Any]):
        self.config = config
        generator = config.get("generator", {})
        self.output_root = Path(generator.get("output_path", "./data/landing"))
        self.output_entity_prefix = generator.get("output_entity_prefix", "retail_customer_intelligence")
        self.state_root = Path(generator.get("state_path", "./data/state"))
        self.seed = generator.get("seed")
        self.rng = random.Random(self.seed)
        self.fake = self._make_faker(self.seed)
        self.initial_customers = int(config.get("initial", {}).get("customers", 100))
        self.initial_products = int(config.get("initial", {}).get("products", 1))
        self.generation = config.get("generation", {})
        self.mutations = config.get("mutations", {})
        self.data_quality = config.get("data_quality", {})
        self.schema_evolution = config.get("schema_evolution", {})
        self.formats = generator.get("formats", {})
        self.state_file = self.state_root / "state.json"
        self.journal_file = self.state_root / "pending_run.json"
        if self.initial_customers < 0 or self.initial_products < 0:
            raise ValueError("Initial entity counts cannot be negative")
        for entity, options in self.mutations.items():
            for key, value in options.items():
                if key.endswith("_probability") and not 0 <= float(value) <= 1:
                    raise ValueError(f"{entity}.{key} must be between 0 and 1")
        for scenario, options in self.data_quality.items():
            probability = float(options.get("probability", 0))
            if not 0 <= probability <= 1:
                raise ValueError(f"data_quality.{scenario}.probability must be between 0 and 1")

    @staticmethod
    def _make_faker(seed: int | None) -> Any:
        try:
            from faker import Faker  # type: ignore[import-not-found]
        except ImportError:
            return None
        fake = Faker("en_US")
        if seed is not None:
            fake.seed_instance(seed)
        return fake

    def _fake(self, method: str, fallback: str) -> str:
        if self.fake is not None:
            return str(getattr(self.fake, method)())
        return fallback

    def _new_id(self, state: dict[str, Any], entity: str) -> str:
        sequence = state["counters"].get(entity, 1)
        state["counters"][entity] = sequence + 1
        return f"{PREFIXES[entity]}-{sequence:06d}"

    @staticmethod
    def _atomic_json(path: Path, value: Any) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(value, stream, ensure_ascii=False, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp_name, path)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)

    def _empty_state(self) -> dict[str, Any]:
        return {"version": 1, "seed": self.seed, "run_number": 0, "last_run_id": None,
                "entities": {name: {} for name in ENTITY_IDS},
                "counters": {name: 1 for name in ENTITY_IDS}}

    def _load_state(self) -> dict[str, Any]:
        if not self.state_file.exists():
            return self._empty_state()
        state = json.loads(self.state_file.read_text(encoding="utf-8"))
        if state.get("version") != 1 or set(state.get("entities", {})) != set(ENTITY_IDS):
            raise ValueError("Unsupported or malformed state file")
        if "seed" in state and state["seed"] != self.seed:
            raise ValueError("Configured seed differs from saved state; use a new state_path to start another simulation")
        if "rng_state" in state:
            self.rng.setstate(_from_json_state(state["rng_state"]))
        if self.fake is not None and "faker_rng_state" in state:
            self.fake.random.setstate(_from_json_state(state["faker_rng_state"]))
        return state

    def _emit(self, events: list[dict[str, Any]], run_id: str, entity: str,
              operation: str, record: dict[str, Any], timestamp: str) -> None:
        events.append({"event_id": f"{run_id}-{len(events) + 1:06d}", "run_id": run_id,
                       "event_type": operation.lower(),
                       "entity": entity, "entity_id": record[ENTITY_IDS[entity]],
                       "operation": operation, "event_timestamp": timestamp, "data": record.copy()})

    def _create_customer(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str,
                         timestamp: str) -> dict[str, Any]:
        entity = "customers"
        ident = self._new_id(state, entity)
        first = self._fake("first_name", f"Customer{ident[-6:]}")
        last = self._fake("last_name", "Retail")
        email = f"{first}.{last}.{ident[-6:]}@example.com".lower().replace(" ", "")
        record = {"customer_id": ident, "first_name": first, "last_name": last, "email": email,
                  "phone": self._fake("phone_number", f"+1-555-{int(ident[-6:]):06d}"),
                  "birth_date": (date(1950, 1, 1) + timedelta(days=self.rng.randrange(18000))).isoformat(),
                  "gender": self.rng.choice(["female", "male", "non_binary", "unknown"]),
                  "country": "United States", "city": self._fake("city", "Springfield"),
                  "registration_date": timestamp, "customer_segment": "new", "is_active": True,
                  "created_at": timestamp, "updated_at": timestamp}
        state["entities"][entity][ident] = record
        self._emit(events, run_id, entity, "CREATE", record, timestamp)
        return record

    def _create_product(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str,
                        timestamp: str) -> dict[str, Any]:
        entity = "products"
        ident = self._new_id(state, entity)
        categories = ["Electronics", "Clothing", "Home", "Sports", "Books", "Beauty"]
        record = {"product_id": ident, "product_name": self._fake("catch_phrase", f"Product {ident}"),
                  "category": self.rng.choice(categories), "brand": self._fake("company", "Retail Brand"),
                  "description": self._fake("sentence", f"Synthetic description for {ident}."),
                  "price": money(self.rng.uniform(5, 500)), "stock_quantity": self.rng.randint(1, 500),
                  "is_available": True, "created_at": timestamp, "updated_at": timestamp}
        state["entities"][entity][ident] = record
        self._emit(events, run_id, entity, "CREATE", record, timestamp)
        return record

    def _create_record(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str,
                       entity: str, record: dict[str, Any], timestamp: str) -> dict[str, Any]:
        ident_key = ENTITY_IDS[entity]
        ident = self._new_id(state, entity)
        record = {ident_key: ident, **record}
        state["entities"][entity][ident] = record
        self._emit(events, run_id, entity, "CREATE", record, timestamp)
        return record

    def _active(self, state: dict[str, Any], entity: str) -> list[dict[str, Any]]:
        records = list(state["entities"][entity].values())
        if entity == "customers":
            return [r for r in records if r["is_active"]]
        if entity == "products":
            return [r for r in records if r["is_available"] and r["stock_quantity"] > 0]
        return records

    def _initialise(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str, timestamp: str) -> None:
        if state["run_number"] != 0:
            return
        for _ in range(self.initial_customers):
            self._create_customer(state, events, run_id, timestamp)
        for _ in range(self.initial_products):
            self._create_product(state, events, run_id, timestamp)

    def _bounded_count(self, entity: str, operation: str) -> int:
        section = self.generation.get(entity, {})
        if not section.get("enabled", True):
            return 0
        low = int(section.get(f"{operation}_min", 0))
        high = int(section.get(f"{operation}_max", low))
        if low < 0 or high < low:
            raise ValueError(f"Invalid {entity}.{operation} range")
        return self.rng.randint(low, high)

    def _generate_batch(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str,
                        timestamp: str) -> None:
        is_initial_run = state["run_number"] == 0
        self._initialise(state, events, run_id, timestamp)
        customers = self._active(state, "customers")
        products = self._active(state, "products")
        # Apply configured customer/product creation and updates.
        for entity, creator in (("customers", self._create_customer), ("products", self._create_product)):
            section = self.generation.get(entity, {})
            if section.get("enabled", True) and not is_initial_run:
                for _ in range(self._bounded_count(entity, "create")):
                    creator(state, events, run_id, timestamp)
                pool = ([r for r in state["entities"][entity].values() if r["is_available"]]
                        if entity == "products" else self._active(state, entity))
                mutation = self.mutations.get(entity, {})
                for record in pool:
                    if self.rng.random() < float(mutation.get("update_probability", 0)):
                        before = record.copy()
                        if entity == "customers":
                            record["city"] = self._fake("city", "Springfield")
                            record["customer_segment"] = self.rng.choice(["new", "regular", "vip"])
                        else:
                            record["price"] = money(self.rng.uniform(5, 500))
                            record["stock_quantity"] = self.rng.randint(0, 500)
                            # A zero-stock item can be restocked on a later run.
                            record["is_available"] = True
                        record["updated_at"] = timestamp
                        if before != record:
                            self._emit(events, run_id, entity, "UPDATE", record, timestamp)
                pool = self._active(state, entity)
                for record in pool:
                    if self.rng.random() < float(mutation.get("delete_probability", 0)):
                        if entity == "customers":
                            record["is_active"] = False
                        else:
                            record["is_available"] = False
                        record["updated_at"] = timestamp
                        self._emit(events, run_id, entity, "DELETE", record, timestamp)
        customers = self._active(state, "customers")
        products = self._active(state, "products")
        if not customers or not products:
            return
        self._advance_orders(state, events, run_id, timestamp)
        # Carts retain a price snapshot and can later be abandoned or converted.
        for _ in range(self._bounded_count("carts", "create")):
            customer = self.rng.choice(customers)
            product = self.rng.choice(products)
            cart = self._create_record(state, events, run_id, "carts", {
                "customer_id": customer["customer_id"], "cart_status": "active",
                "created_at": timestamp, "updated_at": timestamp}, timestamp)
            if self.generation.get("cart_items", {}).get("enabled", True):
                self._create_record(state, events, run_id, "cart_items", {
                    "cart_id": cart["cart_id"], "product_id": product["product_id"],
                    "quantity": 1, "unit_price": product["price"], "added_at": timestamp}, timestamp)
        for cart in state["entities"]["carts"].values():
            if cart["cart_status"] == "active" and self.rng.random() < 0.05:
                cart["cart_status"] = "abandoned"
                cart["updated_at"] = timestamp
                self._emit(events, run_id, "carts", "UPDATE", cart, timestamp)
        # Browsing activity is independent; transaction records use valid foreign keys.
        act_count = self._bounded_count("customer_activity", "create")
        for _ in range(act_count):
            customer = self.rng.choice(customers)
            product = self.rng.choice(products)
            kind = self.rng.choice(["page_view", "product_view", "search", "add_to_cart", "login"])
            self._create_record(state, events, run_id, "customer_activity", {
                "customer_id": customer["customer_id"], "session_id": str(uuid.uuid4()), "event_type": kind,
                "product_id": product["product_id"] if kind in {"product_view", "add_to_cart"} else None,
                "event_timestamp": timestamp, "ingestion_timestamp": timestamp,
                "device_type": self.rng.choice(["mobile", "desktop", "tablet"]),
                "source": self.rng.choice(["direct", "search", "email", "social"]),
                "page_url": f"/products/{product['product_id']}"}, timestamp)
        order_count = self._bounded_count("orders", "create")
        for _ in range(order_count):
            customer = self.rng.choice(customers)
            product = self.rng.choice(products)
            quantity = self.rng.randint(1, min(3, max(1, product["stock_quantity"])))
            unit_price = Decimal(product["price"])
            total = money(unit_price * quantity)
            order = self._create_record(state, events, run_id, "orders", {
                "customer_id": customer["customer_id"], "order_date": timestamp, "order_status": "confirmed",
                "total_amount": total, "currency": "USD", "shipping_address": self._fake("address", "1 Main St, Springfield"),
                "created_at": timestamp, "updated_at": timestamp}, timestamp)
            if self.generation.get("order_items", {}).get("enabled", True):
                self._create_record(state, events, run_id, "order_items", {
                    "order_id": order["order_id"], "product_id": product["product_id"], "quantity": quantity,
                    "unit_price": money(unit_price), "discount_amount": "0.00", "line_total": total}, timestamp)
            product["stock_quantity"] = max(0, product["stock_quantity"] - quantity)
            product["updated_at"] = timestamp
            self._emit(events, run_id, "products", "UPDATE", product, timestamp)
            payment_status = self.rng.choices(["successful", "failed", "pending"], [0.85, 0.10, 0.05])[0]
            if self.generation.get("payments", {}).get("enabled", True):
                self._create_record(state, events, run_id, "payments", {
                    "order_id": order["order_id"], "customer_id": customer["customer_id"],
                    "payment_method": self.rng.choice(["card", "paypal", "wallet", "bank_transfer"]),
                    "payment_amount": total, "payment_status": payment_status, "payment_date": timestamp,
                    "transaction_reference": str(uuid.uuid4())}, timestamp)
            if (payment_status == "successful"
                    and self.generation.get("payments", {}).get("enabled", True)
                    and self.generation.get("shipments", {}).get("enabled", True)):
                shipment = self._create_record(state, events, run_id, "shipments", {
                    "order_id": order["order_id"], "carrier": self.rng.choice(["Parcel Post", "FastShip", "Global Courier"]),
                    "tracking_number": str(uuid.uuid4()).replace("-", "").upper(), "shipment_status": "preparing",
                    "shipped_at": None, "estimated_delivery_at": (datetime.now(UTC) + timedelta(days=3)).isoformat(),
                    "delivered_at": None}, timestamp)
                del shipment
        review_count = self._bounded_count("reviews", "create")
        delivered_orders = [o for o in state["entities"]["orders"].values() if o["order_status"] == "delivered"]
        for _ in range(min(review_count, len(delivered_orders))):
            order = self.rng.choice(delivered_orders)
            item = next(i for i in state["entities"]["order_items"].values() if i["order_id"] == order["order_id"])
            self._create_record(state, events, run_id, "reviews", {
                "customer_id": order["customer_id"], "product_id": item["product_id"], "order_id": order["order_id"],
                "rating": self.rng.randint(1, 5), "review_text": self._fake("sentence", "Good product."),
                "review_date": timestamp, "is_verified": True}, timestamp)

    def _advance_orders(self, state: dict[str, Any], events: list[dict[str, Any]], run_id: str,
                        timestamp: str) -> None:
        """Advance only valid order and shipment lifecycle transitions."""
        entity_state = state["entities"]
        payments_by_order = {
            payment["order_id"]: payment for payment in entity_state["payments"].values()
            if payment["payment_status"] == "successful"
        }
        shipments_by_order = {shipment["order_id"]: shipment for shipment in entity_state["shipments"].values()}
        next_order = {"confirmed": "processing", "processing": "shipped", "shipped": "delivered"}
        next_shipment = {"preparing": "shipped", "shipped": "in_transit", "in_transit": "delivered"}
        for order in entity_state["orders"].values():
            current = order["order_status"]
            if current not in next_order or order["order_id"] not in payments_by_order:
                continue
            shipment = shipments_by_order.get(order["order_id"])
            if shipment is None:
                continue
            new_status = next_order[current]
            order["order_status"] = new_status
            order["updated_at"] = timestamp
            self._emit(events, run_id, "orders", "UPDATE", order, timestamp)
            shipment["shipment_status"] = next_shipment[shipment["shipment_status"]]
            shipment["shipped_at"] = timestamp if shipment["shipment_status"] == "shipped" else shipment["shipped_at"]
            shipment["delivered_at"] = timestamp if shipment["shipment_status"] == "delivered" else shipment["delivered_at"]
            self._emit(events, run_id, "shipments", "UPDATE", shipment, timestamp)

    def _apply_quality_scenarios(self, events: list[dict[str, Any]], run_id: str) -> None:
        """Apply opt-in landing-only quality mutations without corrupting simulator state."""
        late = self.data_quality.get("late_events", {})
        max_delay = int(late.get("max_delay_hours", 72))
        if max_delay < 1:
            raise ValueError("data_quality.late_events.max_delay_hours must be positive")
        duplicates = self.data_quality.get("duplicates", {})
        invalid = self.data_quality.get("invalid_records", {})
        for event in list(events):
            data = event["data"]
            if event["entity"] == "customer_activity" and self.schema_evolution.get("enabled", False):
                data["campaign_id"] = f"CMP-{self.rng.randint(1, 20):03d}"
            if (event["entity"] == "customer_activity" and late.get("enabled", False)
                    and self.rng.random() < float(late.get("probability", 0))):
                event_time = datetime.fromisoformat(data["event_timestamp"].replace("Z", "+00:00"))
                data["event_timestamp"] = (event_time - timedelta(hours=self.rng.randint(1, max_delay))).isoformat().replace("+00:00", "Z")
            if invalid.get("enabled", False) and self.rng.random() < float(invalid.get("probability", 0)):
                if event["entity"] == "customers":
                    data["email"] = ""
                elif event["entity"] == "products":
                    data["price"] = "-1.00"
                elif event["entity"] in {"orders", "payments", "shipments", "reviews"}:
                    data["customer_id"] = "MISSING-CUSTOMER"
                elif event["entity"] in {"customer_activity", "carts"}:
                    data["customer_id"] = "MISSING-CUSTOMER"
                elif event["entity"] in {"cart_items", "order_items"}:
                    data["product_id"] = "MISSING-PRODUCT"
                data["data_quality_issue"] = "intentional_invalid_record"
            if duplicates.get("enabled", False) and self.rng.random() < float(duplicates.get("probability", 0)):
                duplicate = json.loads(json.dumps(event))
                duplicate["data"] = data.copy()
                events.append(duplicate)

    def _write_entity_file(self, entity: str, events: list[dict[str, Any]], run_id: str) -> str | None:
        selected = [event for event in events if event["entity"] == entity]
        if not selected:
            return None
        output_format = self.formats.get(entity, "csv" if entity == "customers" else "json").lower()
        if output_format not in {"csv", "json", "jsonl"}:
            raise ValueError(f"Unsupported output format for {entity}: {output_format}")
        prefix = f"{self.output_entity_prefix}__" if self.output_entity_prefix else ""
        folder = self.output_root / f"{prefix}{entity}"
        folder.mkdir(parents=True, exist_ok=True)
        extension = "jsonl" if output_format == "jsonl" else output_format
        filename = f"batch_{run_id}.{extension}"
        target = folder / filename
        if target.exists():
            return str(target)
        fd, temp_name = tempfile.mkstemp(prefix=f".{filename}.", suffix=".tmp", dir=folder)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
                if output_format == "csv":
                    rows = []
                    for event in selected:
                        rows.append({"event_id": event["event_id"], "run_id": run_id, "entity_id": event["entity_id"],
                                     "operation": event["operation"], "event_timestamp": event["event_timestamp"], **event["data"]})
                    fields = list(dict.fromkeys(key for row in rows for key in row))
                    writer = csv.DictWriter(stream, fieldnames=fields)
                    writer.writeheader()
                    writer.writerows(rows)
                elif output_format == "jsonl":
                    for event in selected:
                        stream.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
                else:
                    json.dump(selected, stream, ensure_ascii=False, indent=2)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp_name, target)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)
        return str(target)

    def _commit_pending(self) -> dict[str, Any]:
        journal = json.loads(self.journal_file.read_text(encoding="utf-8"))
        run_id = journal["run_id"]
        written = []
        for entity in ENTITY_IDS:
            path = self._write_entity_file(entity, journal["events"], run_id)
            if path:
                written.append(path)
        self._atomic_json(self.state_file, journal["state"])
        self.journal_file.unlink(missing_ok=True)
        marker = self.state_root / "runs" / f"{run_id}.json"
        self._atomic_json(marker, {"run_id": run_id, "status": "committed", "files": written,
                                   "completed_at": now_iso()})
        return {"run_id": run_id, "run_number": journal["state"]["run_number"], "files": written,
                "event_count": len(journal["events"])}

    def run(self) -> dict[str, Any]:
        self.state_root.mkdir(parents=True, exist_ok=True)
        lock_path = self.state_root / "run.lock"
        lock_stream = lock_path.open("a+b")
        try:
            if os.name == "nt":
                import msvcrt
                lock_stream.seek(0)
                if lock_stream.tell() == 0 and lock_path.stat().st_size == 0:
                    lock_stream.write(b"\0")
                    lock_stream.flush()
                lock_stream.seek(0)
                msvcrt.locking(lock_stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, BlockingIOError) as exc:
            lock_stream.close()
            if isinstance(exc, BlockingIOError) or getattr(exc, "errno", None) in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise ValueError("Another generator run is using this state directory") from exc
            raise
        try:
            return self._run_locked()
        finally:
            if os.name == "nt":
                import msvcrt
                lock_stream.seek(0)
                msvcrt.locking(lock_stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock_stream.fileno(), fcntl.LOCK_UN)
            lock_stream.close()

    def _run_locked(self) -> dict[str, Any]:
        # A pending journal is the commit record for recovery after an interrupted publish.
        if self.journal_file.exists():
            LOG.warning("Recovering unfinished run from journal")
            return self._commit_pending()
        state = self._load_state()
        working = json.loads(json.dumps(state))
        run_number = state["run_number"] + 1
        run_id = f"run_{run_number:06d}_{uuid.uuid4().hex[:8]}"
        timestamp = now_iso()
        events: list[dict[str, Any]] = []
        self._generate_batch(working, events, run_id, timestamp)
        self._apply_quality_scenarios(events, run_id)
        working["seed"] = self.seed
        working["rng_state"] = _to_json_state(self.rng.getstate())
        if self.fake is not None:
            working["faker_rng_state"] = _to_json_state(self.fake.random.getstate())
        working["run_number"] = run_number
        working["last_run_id"] = run_id
        working["last_run_timestamp"] = timestamp
        self._atomic_json(self.journal_file, {"run_id": run_id, "events": events, "state": working})
        return self._commit_pending()
