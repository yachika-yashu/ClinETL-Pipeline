"""
Kafka Consumer - Read messages from Kafka topics

WHY THIS MODULE
===============
This module wraps the Kafka Python client for consuming messages.
Separated from pipeline so Spark Streaming or other processors can
easily read from topics. Handles connection, deserialization, and
offset management.

WHAT IT DOES
============
1. Connect to Kafka broker
2. Subscribe to topics
3. Read messages (blocking or async)
4. Handle deserialization
5. Manage consumer group offsets

COMMON MISTAKES
===============
- Not committing offsets (duplicate processing)
- Not handling ConnectionError gracefully
- Reading all historical messages (use auto_offset_reset carefully)
- Not closing consumer (resource leak)

REAL WORLD USAGE
================
In Step 2+, Spark Structured Streaming will use this pattern to
read clinical trial data. Consumer group ensures exactly-once
processing semantics per patient.
"""

import logging
import json
from typing import Dict, Optional, Generator
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


class ClinicalTrialConsumer:
    """
    Kafka consumer for clinical trial data.
    
    Subscribes to patient, vitals, and lab topics. Handles message
    deserialization and offset management.
    """
    
    def __init__(
        self,
        bootstrap_servers: str = 'kafka:29092',
        group_id: str = 'clinical-trial-group',
        auto_offset_reset: str = 'earliest'
    ):
        """
        Initialize Kafka consumer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            group_id: Consumer group ID (for offset tracking)
            auto_offset_reset: 'earliest' or 'latest' (what to do if no offset stored)
        """
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset
        self.consumer = None
        self._connect()
    
    def _connect(self):
        """Connect to Kafka broker"""
        try:
            logger.info(f"Connecting to Kafka broker: {self.bootstrap_servers}")
            logger.info(f"Consumer group: {self.group_id}")
            
            self.consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
                enable_auto_commit=True,  # Auto-commit offsets
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                # Timeout settings
                session_timeout_ms=30000,
                request_timeout_ms=30000,
                # Consumer config
                max_poll_records=500,  # Batch size
                max_poll_interval_ms=5 * 60 * 1000,  # 5 minutes
            )
            
            logger.info("✓ Successfully connected to Kafka broker")
        except Exception as e:
            logger.error(f"✗ Failed to connect to Kafka: {e}")
            raise
    
    def subscribe_to_topics(self, topics: list):
        """
        Subscribe to one or more topics.
        
        Args:
            topics: List of topic names ['clinical_trial.patients', 'clinical_trial.vitals']
        """
        if self.consumer is None:
            raise RuntimeError("Consumer not connected")
        
        try:
            logger.info(f"Subscribing to topics: {topics}")
            self.consumer.subscribe(topics)
            logger.info("✓ Successfully subscribed to topics")
        except Exception as e:
            logger.error(f"✗ Failed to subscribe to topics: {e}")
            raise
    
    def consume_messages(
        self,
        topics: list,
        timeout_ms: int = 1000,
        max_messages: Optional[int] = None
    ) -> Generator[Dict, None, None]:
        """
        Consume messages from subscribed topics.
        
        Args:
            topics: List of topics to consume from
            timeout_ms: Timeout per poll
            max_messages: Max messages to consume (None = infinite)
        
        Yields:
            Deserialized message dictionaries
        """
        if self.consumer is None:
            raise RuntimeError("Consumer not connected")
        
        self.subscribe_to_topics(topics)
        
        message_count = 0
        try:
            logger.info(f"Starting to consume messages from {topics}...")
            
            for message in self.consumer:
                try:
                    # Extract message value (already deserialized by value_deserializer)
                    data = {
                        'topic': message.topic,
                        'partition': message.partition,
                        'offset': message.offset,
                        'timestamp': message.timestamp,
                        'key': message.key,
                        'value': message.value,
                    }
                    
                    message_count += 1
                    logger.debug(f"Received message #{message_count} from {message.topic}")
                    
                    yield data
                    
                    # Check if we've reached max messages
                    if max_messages and message_count >= max_messages:
                        logger.info(f"Reached max messages limit: {max_messages}")
                        break
                
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to deserialize message: {e}")
                    continue
        
        except Exception as e:
            logger.error(f"Consumer error: {e}")
            raise
    
    def get_committed_offset(self, topic: str, partition: int) -> Optional[int]:
        """
        Get the committed offset for a topic partition.
        
        Args:
            topic: Topic name
            partition: Partition number
        
        Returns:
            Offset number or None if not committed
        """
        if self.consumer is None:
            raise RuntimeError("Consumer not connected")
        
        try:
            from kafka.structs import TopicPartition
            tp = TopicPartition(topic, partition)
            offset = self.consumer.committed(tp)
            return offset
        except Exception as e:
            logger.error(f"Failed to get committed offset: {e}")
            return None
    
    def close(self) -> None:
        """Close consumer connection"""
        if self.consumer:
            logger.info("Closing Kafka consumer...")
            self.consumer.close()
            self.consumer = None
            logger.info("Consumer closed")
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.close()


def create_consumer(
    bootstrap_servers: str = 'kafka:29092',
    group_id: str = 'clinical-trial-group'
) -> ClinicalTrialConsumer:
    """
    Factory function to create a consumer.
    
    Usage:
        consumer = create_consumer()
        for msg in consumer.consume_messages(['clinical_trial.patients']):
            print(msg['value'])
        consumer.close()
    """
    return ClinicalTrialConsumer(bootstrap_servers, group_id)
