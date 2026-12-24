
import json

from kafka import KafkaProducer

from backend.kafka_integration.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    PRODUCT_TOPIC
)

from backend.extraction import extract_products


# 1. Create Kafka Producer
def create_producer():

    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
        acks="all",
        retries=5
    )


# 2. Send one product to Kafka
def send_product(producer, product):

    product_id = product.get("id")

    if product_id is None:
        raise ValueError("Product must contain an id")

    future = producer.send(
        PRODUCT_TOPIC,
        key=product_id,
        value=product
    )

    result = future.get(timeout=10)

    print(
        f"Product {product_id} sent successfully "
        f"to partition {result.partition}, "
        f"offset {result.offset}",
        flush=True
    )


# 3. Collect products from DummyJSON and publish them
def send_products_from_api():

    producer = create_producer()

    try:

        print("Extracting products from DummyJSON...")

        df = extract_products()

        products = json.loads(
            df.to_json(orient="records")
        )

        print("Products collected:", len(products))

        for product in products:

            send_product(producer, product)

        print("All products published to Kafka!")

    finally:

        producer.flush()
        producer.close()


# 4. Main execution
if __name__ == "__main__":

    send_products_from_api()
