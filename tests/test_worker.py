import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.services import worker


@pytest.mark.asyncio
async def test_worker_skips_newer_failed_transaction(monkeypatch):
    failed = {
        "transaction_id": "failed",
        "amount": -50,
        "timestamp": "2025-04-07T08:23:02",
        "status": "failed",
    }
    successful = {
        "transaction_id": "successful",
        "amount": 100,
        "timestamp": "2025-04-07T08:23:01",
        "status": "success",
    }

    def find_latest(query, **options):
        return next(
            transaction
            for transaction in (failed, successful)
            if transaction["status"] == query.get("status", transaction["status"])
        )

    collection = SimpleNamespace(
        aggregate=MagicMock(),
        find_one=AsyncMock(side_effect=find_latest),
        update_one=AsyncMock(return_value=SimpleNamespace(modified_count=1)),
    )
    db = SimpleNamespace(transactions=collection)
    monkeypatch.setattr(worker, "get_database", AsyncMock(return_value=db))

    message = json.dumps({"user_id": 42, "transaction_id": "current", "amount": 25})
    await worker.process_transaction(message)

    collection.update_one.assert_awaited_once()
    query, update = collection.update_one.await_args.args
    assert query == {"transaction_id": "current"}
    assert update["$set"]["last_transaction_id"] == successful["transaction_id"]
    assert update["$set"]["last_amount"] == successful["amount"]
    assert update["$set"]["last_timestamp"] == successful["timestamp"]
    collection.find_one.assert_awaited_once_with(
        {"user_id": 42, "status": "success", "transaction_id": {"$ne": "current"}},
        sort=[("timestamp", -1)],
    )


@pytest.mark.asyncio
async def test_worker_does_not_count_current_transaction_twice(monkeypatch):
    transactions = [
        {"user_id": 42, "transaction_id": "previous", "amount": 100, "status": "success"},
        {"user_id": 42, "transaction_id": "current", "amount": 25, "status": "success"},
    ]

    async def aggregate(pipeline):
        criteria = pipeline[0]["$match"]
        total = sum(
            tx["amount"] for tx in transactions
            if tx["user_id"] == criteria["user_id"]
            and tx["status"] == criteria["status"]
            and tx["transaction_id"] != criteria.get("transaction_id", {}).get("$ne")
        )
        yield {"total_amount": total}

    collection = SimpleNamespace(
        aggregate=aggregate,
        find_one=AsyncMock(return_value=None),
        update_one=AsyncMock(return_value=SimpleNamespace(modified_count=1)),
    )
    monkeypatch.setattr(worker, "get_database", AsyncMock(return_value=SimpleNamespace(transactions=collection)))

    message = json.dumps({"user_id": 42, "transaction_id": "current", "amount": 25})
    await worker.process_transaction(message)

    update = collection.update_one.await_args.args[1]["$set"]
    assert update["total_before"] == 100
    assert update["total_after"] == 125
