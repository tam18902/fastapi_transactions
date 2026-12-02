import json
import time
import asyncio
import logging
from app.core.redis_client import get_redis
from app.core.database import get_database

logger = logging.getLogger(__name__)

async def process_transaction(message: str):
    """
    Process a single transaction from Redis stream.
    Adds extra info like totals and last transaction.
    """
    try:
        db = await get_database()
        tx = json.loads(message)
        user_id = tx["user_id"]
        transaction_id = tx["transaction_id"]

        logger.info(f"Processing transaction {transaction_id} for user {user_id}")

        # Get total successful transactions before this one
        total_before = 0
        pipeline = [
            {"$match": {"user_id": user_id, "status": "success", "transaction_id": {"$ne": transaction_id}}},
            {"$group": {"_id": "$user_id", "total_amount": {"$sum": "$amount"}}}
        ]
        async for doc in db.transactions.aggregate(pipeline):
            total_before = doc.get("total_amount", 0)

        # Add this transaction amount to get total after
        total_after = total_before + tx["amount"]

        # Get the last successful transaction (excluding this one)
        last_tx = await db.transactions.find_one(
            {
                "user_id": user_id,
                "status": "success",
                "transaction_id": {"$ne": transaction_id},
            },
            sort=[("timestamp", -1)]
        )

        # Collect info from last transaction
        last_transaction_id = last_tx["transaction_id"] if last_tx else None
        last_amount = last_tx["amount"] if last_tx else None
        last_timestamp = last_tx["timestamp"] if last_tx else None

        # Time taken to process this transaction
        processing_time = time.time() - tx.get("start_time", time.time())

        # Update this transaction in the DB
        enrich_update = {
            "total_before": total_before,
            "total_after": total_after,
            "last_transaction_id": last_transaction_id,
            "last_amount": last_amount,
            "last_timestamp": last_timestamp,
            "processing_time": processing_time,
            "status": "success"
        }

        result = await db.transactions.update_one(
            {"transaction_id": transaction_id},
            {"$set": enrich_update}
        )

        if result.modified_count == 1:
            logger.info(f"Transaction {transaction_id} updated successfully.")
        else:
            logger.warning(f"Transaction {transaction_id} not found or not updated.")

    except Exception as e:
        logger.exception(f"Failed to process transaction: {str(e)}")

async def start_worker():
    """
    Start the worker that listens to Redis and processes transactions.
    """
    redis = await get_redis()
    pubsub = redis.pubsub()
    await pubsub.subscribe("transactions:stream")
    logger.info("Worker started and listening on channel: transactions:stream")

    while True:
        try:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message:
                data = message["data"]
                if isinstance(data, bytes):
                    data = data.decode("utf-8")
                await process_transaction(data)
            await asyncio.sleep(0.1)
        except Exception as e:
            logger.exception("Worker error")
